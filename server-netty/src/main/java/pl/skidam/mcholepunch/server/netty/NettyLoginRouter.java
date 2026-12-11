package pl.skidam.mcholepunch.server.netty;

import java.io.EOFException;
import java.io.IOException;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

import io.netty.bootstrap.Bootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelOption;
import io.netty.channel.ChannelPipeline;
import io.netty.channel.ReflectiveChannelFactory;
import io.netty.util.ReferenceCountUtil;

import pl.skidam.mcholepunch.Marker;
import pl.skidam.mcholepunch.internal.DebugLog;
import pl.skidam.mcholepunch.internal.protocol.HolepunchMarker;
import pl.skidam.mcholepunch.internal.protocol.LoginCodec;
import pl.skidam.mcholepunch.internal.protocol.LoginPeek;
import pl.skidam.mcholepunch.internal.protocol.VarInts;

/**
 * Relays marker logins from a proxy's listener to the server that should claim them. Sits on the
 * raw client stream; every connection that is not a marker login {@link Routes} picks a target
 * for is replayed to the rest of the pipeline untouched.
 *
 * <p>
 * A relayed login is re-sealed under the target's marker and carries {@link #RELAY_USERNAME},
 * which vanilla cannot decode, so a target that does not claim it never logs a player in. The
 * client's bytes past the Login Start only reach the target after it answers with the
 * {@link HolepunchMarker#claimProof claim proof}; any other answer closes both ends.
 *
 * <p>
 * A connection gets {@link NettyLoginNegotiator#DEFAULT_RESPONSE_TIMEOUT} to show what it is. Once
 * it is routed, the target gets {@link #CLAIM_TIMEOUT} to accept the connection and claim the login,
 * and a target that does neither is reported through {@link Routes#failed}.
 */
public final class NettyLoginRouter extends ChannelInboundHandlerAdapter {
	public static final String HANDLER_NAME = "mcholepunch-login-router";
	/** One character over vanilla's 16-character name limit. */
	public static final String RELAY_USERNAME = "mcholepunch-relay";
	/** How long a routed target has to accept the connection and claim the login. */
	public static final Duration CLAIM_TIMEOUT = Duration.ofSeconds(10);

	private final Routes routes;
	private final Duration undecidedTimeout;
	private final Duration claimTimeout;
	private ByteBuf pending;
	private ScheduledFuture<?> fuse;
	private Channel server;
	private boolean routing;
	/** Set once a routed login is spliced, reported as failed, or abandoned by its client. */
	private boolean settled;

	public NettyLoginRouter(Routes routes) {
		this(routes, NettyLoginNegotiator.DEFAULT_RESPONSE_TIMEOUT, CLAIM_TIMEOUT);
	}

	NettyLoginRouter(Routes routes, Duration undecidedTimeout, Duration claimTimeout) {
		this.routes = Objects.requireNonNull(routes, "routes");
		this.undecidedTimeout = Objects.requireNonNull(undecidedTimeout, "undecidedTimeout");
		this.claimTimeout = Objects.requireNonNull(claimTimeout, "claimTimeout");
	}

	public interface Routes {
		/** Where a marker login goes; empty replays it to the pipeline. Runs on the client's event loop. */
		Optional<Target> route(Login login);

		/** Called once both ends are spliced, before any relayed byte moves. */
		default void relaying(Channel client, Channel server) {}

		/** A routed login that never reached a claim: the target was down, silent, closed, or not a holepunch server. */
		default void failed(Login login, Target target, String reason) {}
	}

	/** A marker login as the client sent it. */
	public record Login(Channel channel, Marker marker, String host, int port, int protocolVersion) {}

	public record Target(SocketAddress address, Marker marker) {
		public Target {
			Objects.requireNonNull(address, "address");
			Objects.requireNonNull(marker, "marker");
		}
	}

	@Override
	public void handlerAdded(ChannelHandlerContext ctx) {
		pending = ctx.alloc().buffer();
		fuse = ctx.executor().schedule(() -> {
			ctx.close();
		}, undecidedTimeout.toNanos(), TimeUnit.NANOSECONDS);
	}

	@Override
	public void handlerRemoved(ChannelHandlerContext ctx) {
		cancelFuse();
		releasePending();
	}

	@Override
	public void channelRead(ChannelHandlerContext ctx, Object msg) {
		if (!(msg instanceof ByteBuf input)) {
			// A decoder ahead of the router (a PROXY protocol header, say) speaks before the client does.
			if (routing) ReferenceCountUtil.release(msg);
			else ctx.fireChannelRead(msg);
			return;
		}
		pending.writeBytes(input);
		input.release();
		if (routing) return;
		LoginPeek peek = LoginPeek.peek(pending.nioBuffer());
		if (peek.status() == LoginPeek.Status.NEED_MORE) return;
		Optional<Marker> marker = peek.status() == LoginPeek.Status.LOGIN ? HolepunchMarker.markerOf(peek.loginStart().profileId()) : Optional.empty();
		if (marker.isEmpty()) {
			replay(ctx);
			return;
		}
		LoginCodec.Handshake handshake = peek.handshake();
		Login login = new Login(ctx.channel(), marker.get(), handshake.host(), handshake.port(), handshake.protocolVersion());
		Optional<Target> target;
		try {
			target = routes.route(login);
		} catch (RuntimeException exception) {
			DebugLog.hardError("ROUTER", 0, "login routing failed", exception);
			ctx.close();
			return;
		}
		if (target.isEmpty()) {
			replay(ctx);
			return;
		}
		routing = true;
		// The undecided fuse would close a routed client without a report; the claim deadline replaces it.
		cancelFuse();
		connect(ctx, peek, login, target.get());
	}

	@Override
	public void channelInactive(ChannelHandlerContext ctx) throws Exception {
		// The client left; whatever the target does now is not its failure.
		settled = true;
		if (server != null) server.close();
		super.channelInactive(ctx);
	}

	@Override
	public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
		ctx.close();
	}

	private void replay(ChannelHandlerContext ctx) {
		cancelFuse();
		ByteBuf held = pending;
		pending = null;
		if (held.isReadable()) {
			ctx.fireChannelRead(held);
		} else {
			held.release();
		}
		ctx.pipeline().remove(this);
	}

	private void connect(ChannelHandlerContext ctx, LoginPeek peek, Login login, Target target) {
		Channel client = ctx.channel();
		client.config().setAutoRead(false);
		stripAfter(ctx);
		UUID resealed = HolepunchMarker.reseal(peek.loginStart().profileId(), target.marker()).orElseThrow();
		ByteBuf opening;
		try {
			opening = Unpooled.wrappedBuffer(pending.retainedSlice(0, peek.handshakeEnd()), Unpooled.wrappedBuffer(LoginCodec.loginStart(RELAY_USERNAME, resealed)));
		} catch (IOException exception) {
			ctx.close();
			return;
		}
		pending.readerIndex(peek.end());
		// Bounds the connect too: closing a channel that is still connecting fails its connect.
		fuse = ctx.executor().schedule(() -> fail(ctx, login, target, "did not claim the login within " + claimTimeout.toMillis() + " ms"), claimTimeout.toNanos(), TimeUnit.NANOSECONDS);
		ClaimWatcher watcher = new ClaimWatcher(ctx, login, target, HolepunchMarker.claimProof(resealed));
		ChannelFuture connecting = new Bootstrap().group(client.eventLoop()).channelFactory(new ReflectiveChannelFactory<Channel>(client.getClass())).option(ChannelOption.TCP_NODELAY, true).handler(watcher)
				.connect(target.address());
		server = connecting.channel();
		connecting.addListener((ChannelFutureListener) future -> {
			if (!future.isSuccess()) {
				opening.release();
				fail(ctx, login, target, "unable to connect: " + future.cause());
				return;
			}
			if (!client.isActive()) {
				opening.release();
				future.channel().close();
				return;
			}
			future.channel().writeAndFlush(opening);
		});
	}

	private void splice(ChannelHandlerContext ctx, ChannelHandlerContext serverCtx, ByteBuf serverBytes) {
		Channel client = ctx.channel();
		Channel target = serverCtx.channel();
		settled = true;
		cancelFuse();
		ByteBuf clientBytes = pending;
		pending = null;
		routes.relaying(client, target);
		client.pipeline().replace(this, Relay.NAME, new Relay(target));
		target.pipeline().replace(serverCtx.handler(), Relay.NAME, new Relay(client));
		client.writeAndFlush(serverBytes);
		if (clientBytes.isReadable()) {
			target.writeAndFlush(clientBytes);
		} else {
			clientBytes.release();
		}
		client.config().setAutoRead(true);
	}

	/** Reports a routed login once and closes both ends. */
	private void fail(ChannelHandlerContext ctx, Login login, Target target, String reason) {
		if (settled) return;
		settled = true;
		cancelFuse();
		routes.failed(login, target, reason);
		if (server != null) server.close();
		ctx.close();
	}

	private static void stripAfter(ChannelHandlerContext ctx) {
		ChannelPipeline pipeline = ctx.pipeline();
		List<ChannelHandler> after = new ArrayList<>();
		boolean found = false;
		for (Map.Entry<String, ChannelHandler> entry : pipeline.toMap().entrySet()) {
			if (found) after.add(entry.getValue());
			found |= entry.getValue() == ctx.handler();
		}
		after.forEach(pipeline::remove);
	}

	private void cancelFuse() {
		if (fuse != null) {
			fuse.cancel(false);
			fuse = null;
		}
	}

	private void releasePending() {
		if (pending != null) {
			pending.release();
			pending = null;
		}
	}

	/** Holds the target's first bytes until they prove it claimed the login. */
	private final class ClaimWatcher extends ChannelInboundHandlerAdapter {
		private final ChannelHandlerContext clientCtx;
		private final Login login;
		private final Target target;
		private final byte[] proof;
		private ByteBuf received;

		ClaimWatcher(ChannelHandlerContext clientCtx, Login login, Target target, byte[] proof) {
			this.clientCtx = clientCtx;
			this.login = login;
			this.target = target;
			this.proof = proof;
		}

		@Override
		public void handlerAdded(ChannelHandlerContext ctx) {
			received = ctx.alloc().buffer();
		}

		@Override
		public void handlerRemoved(ChannelHandlerContext ctx) {
			if (received != null) received.release();
			received = null;
		}

		@Override
		public void channelRead(ChannelHandlerContext ctx, Object msg) {
			if (!(msg instanceof ByteBuf input)) {
				ReferenceCountUtil.release(msg);
				reject(ctx, "unexpected message");
				return;
			}
			received.writeBytes(input);
			input.release();
			ByteBuffer stream = received.nioBuffer();
			int length;
			try {
				length = VarInts.read(stream);
			} catch (EOFException exception) {
				return;
			} catch (IOException exception) {
				reject(ctx, "malformed frame");
				return;
			}
			if (length <= 0 || length > LoginPeek.MAX_FRAME_BYTES) {
				reject(ctx, "answered with something other than an encryption request");
				return;
			}
			if (stream.remaining() < length) return;
			stream.limit(stream.position() + length);
			byte[] token;
			try {
				token = LoginCodec.readEncryptionRequest(stream).verifyToken();
			} catch (IOException exception) {
				reject(ctx, "did not claim the login; is it a holepunch server with this marker?");
				return;
			}
			if (!MessageDigest.isEqual(token, proof)) {
				reject(ctx, "answered with a vanilla encryption request; it did not claim the login");
				return;
			}
			ByteBuf serverBytes = received;
			received = null;
			splice(clientCtx, ctx, serverBytes);
		}

		@Override
		public void channelInactive(ChannelHandlerContext ctx) {
			reject(ctx, "closed before claiming the login");
		}

		@Override
		public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
			reject(ctx, "failed: " + cause);
		}

		private void reject(ChannelHandlerContext ctx, String reason) {
			fail(clientCtx, login, target, reason);
			ctx.close();
		}
	}

	/** Copies bytes one way, pausing the source while the destination is backed up. */
	private static final class Relay extends ChannelInboundHandlerAdapter {
		static final String NAME = "mcholepunch-relay";
		private final Channel peer;

		Relay(Channel peer) {
			this.peer = peer;
		}

		@Override
		public void channelRead(ChannelHandlerContext ctx, Object msg) {
			peer.write(msg, peer.voidPromise());
			if (!peer.isWritable()) ctx.channel().config().setAutoRead(false);
		}

		@Override
		public void channelReadComplete(ChannelHandlerContext ctx) {
			peer.flush();
		}

		@Override
		public void channelWritabilityChanged(ChannelHandlerContext ctx) {
			if (ctx.channel().isWritable()) peer.config().setAutoRead(true);
			ctx.fireChannelWritabilityChanged();
		}

		@Override
		public void channelInactive(ChannelHandlerContext ctx) {
			peer.writeAndFlush(Unpooled.EMPTY_BUFFER).addListener(ChannelFutureListener.CLOSE);
		}

		@Override
		public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
			ctx.close();
		}
	}
}
