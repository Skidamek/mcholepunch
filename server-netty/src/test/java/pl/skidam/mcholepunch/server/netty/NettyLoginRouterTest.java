package pl.skidam.mcholepunch.server.netty;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;

import pl.skidam.mcholepunch.HolepunchConnection;
import pl.skidam.mcholepunch.HolepunchHandler;
import pl.skidam.mcholepunch.HolepunchOptions;
import pl.skidam.mcholepunch.HolepunchRoute;
import pl.skidam.mcholepunch.Marker;
import pl.skidam.mcholepunch.internal.HolepunchRequest;
import pl.skidam.mcholepunch.internal.client.NioHolepunchClient;
import pl.skidam.mcholepunch.internal.protocol.LoginCodec;

class NettyLoginRouterTest {
	private static final int TIMEOUT_SECONDS = 15;
	private static final Marker BACKEND = Marker.derive("test:backend");
	private static final Marker PROXY = Marker.derive("test:proxy");

	private EventLoopGroup group;
	private KeyPair keyPair;
	private NettyChannelRegistry.Registration registration;
	private final AtomicReference<HolepunchConnection> backendConnection = new AtomicReference<>();
	private final LinkedBlockingQueue<String> backendReceived = new LinkedBlockingQueue<>();
	private final LinkedBlockingQueue<String> failures = new LinkedBlockingQueue<>();
	private final LinkedBlockingQueue<byte[]> replayed = new LinkedBlockingQueue<>();

	@BeforeEach
	void start() throws Exception {
		KeyPairGenerator generator = KeyPairGenerator.getInstance("RSA");
		generator.initialize(512);
		keyPair = generator.generateKeyPair();
		group = new NioEventLoopGroup(2);
		registration = NettyChannelRegistry.register(1024 * 1024, (channel, connection) -> {
			backendConnection.set(connection);
			channel.pipeline().addLast(new ChannelInboundHandlerAdapter() {
				@Override
				public void channelRead(ChannelHandlerContext ctx, Object msg) {
					ByteBuf frame = (ByteBuf) msg;
					backendReceived.add(frame.toString(StandardCharsets.UTF_8));
					frame.release();
				}
			});
		});
	}

	@AfterEach
	void stop() throws Exception {
		registration.close();
		group.shutdownGracefully(0, 2, TimeUnit.SECONDS).sync();
	}

	@Test
	void relaysAMarkerLoginToTheServerThatClaimsIt() throws Exception {
		Channel backend = listen(channel -> {
			channel.pipeline().addFirst("splitter", new VanillaFrameDecoder(64 * 1024));
			NettyLoginClaimHandler.install(channel.pipeline(), keyPair, BACKEND, true);
		});
		Channel proxy = proxy(login -> login.marker().equals(PROXY) ? Optional.of(new NettyLoginRouter.Target(backend.localAddress(), BACKEND)) : Optional.empty());

		HolepunchConnection client = connect(proxy, PROXY).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
		client.write(ByteBuffer.wrap("through the relay".getBytes(StandardCharsets.UTF_8))).toCompletableFuture().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
		assertEquals("through the relay", backendReceived.poll(TIMEOUT_SECONDS, TimeUnit.SECONDS));
		assertArrayEquals(client.transportSecret(), backendConnection.get().transportSecret());
		assertTrue(failures.isEmpty(), failures.toString());
		client.close();
	}

	@Test
	void neverHandsTheClientToAServerThatDidNotClaim() throws Exception {
		LinkedBlockingQueue<String> vanillaReceived = new LinkedBlockingQueue<>();
		Channel vanilla = listen(channel -> channel.pipeline().addLast(new ChannelInboundHandlerAdapter() {
			@Override
			public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
				ByteBuf bytes = (ByteBuf) msg;
				vanillaReceived.add(ByteBufUtil.hexDump(bytes));
				bytes.release();
				ByteBuffer request = LoginCodec.encryptionRequestPacket(keyPair.getPublic().getEncoded(), new byte[]{1, 2, 3, 4}, true);
				ByteBuf frame = Unpooled.buffer();
				frame.writeByte(request.remaining());
				frame.writeBytes(request);
				ctx.writeAndFlush(frame);
			}
		}));
		Channel proxy = proxy(login -> Optional.of(new NettyLoginRouter.Target(vanilla.localAddress(), BACKEND)));

		ExecutionException failure = assertThrows(ExecutionException.class, () -> connect(proxy, PROXY).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
		assertTrue(failures.poll(TIMEOUT_SECONDS, TimeUnit.SECONDS).contains("did not claim"), String.valueOf(failure.getCause()));
		String opening = vanillaReceived.poll(TIMEOUT_SECONDS, TimeUnit.SECONDS);
		assertTrue(opening.contains(ByteBufUtil.hexDump(NettyLoginRouter.RELAY_USERNAME.getBytes(StandardCharsets.UTF_8))), "the relayed login carries the undecodable name");
		assertTrue(vanillaReceived.isEmpty(), "nothing past the Login Start may reach an unclaimed server");
	}

	@Test
	void reportsATargetThatNeverAnswers() throws Exception {
		LinkedBlockingQueue<Boolean> silentAccepted = new LinkedBlockingQueue<>();
		Channel silent = listen(channel -> silentAccepted.add(true));
		// The undecided fuse is shorter than the claim deadline, so it must not be what ends the login.
		Channel proxy = proxy(login -> Optional.of(new NettyLoginRouter.Target(silent.localAddress(), BACKEND)), Duration.ofMillis(200), Duration.ofMillis(1500));

		assertThrows(ExecutionException.class, () -> connect(proxy, PROXY).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
		assertTrue(silentAccepted.poll(TIMEOUT_SECONDS, TimeUnit.SECONDS), "the target accepted the relay");
		String reason = failures.poll(TIMEOUT_SECONDS, TimeUnit.SECONDS);
		assertTrue(reason != null && reason.contains("did not claim the login within 1500 ms"), String.valueOf(reason));
		assertTrue(failures.isEmpty(), "a failed login is reported once");
	}

	@Test
	void replaysEverythingElseUntouched() throws Exception {
		Channel proxy = proxy(login -> Optional.empty());
		byte[] status = {7, 0, 0, 1, 'a', 0, 1, 1, 1, 0};
		try (Socket socket = new Socket()) {
			socket.connect(proxy.localAddress());
			OutputStream output = socket.getOutputStream();
			output.write(status);
			output.flush();
			assertArrayEquals(status, replayed.poll(TIMEOUT_SECONDS, TimeUnit.SECONDS));
		}
	}

	@Test
	void letsMessagesFromEarlierDecodersPass() {
		EmbeddedChannel channel = new EmbeddedChannel(new NettyLoginRouter(login -> Optional.empty()));
		channel.writeInbound("proxy header");
		assertEquals("proxy header", channel.readInbound());
		assertTrue(channel.pipeline().get(NettyLoginRouter.class) != null, "the router keeps waiting for the client's first bytes");
		channel.finishAndReleaseAll();
	}

	private Channel proxy(Function<NettyLoginRouter.Login, Optional<NettyLoginRouter.Target>> routing) throws InterruptedException {
		return proxy(routing, NettyLoginNegotiator.DEFAULT_RESPONSE_TIMEOUT, NettyLoginRouter.CLAIM_TIMEOUT);
	}

	private Channel proxy(Function<NettyLoginRouter.Login, Optional<NettyLoginRouter.Target>> routing, Duration undecided, Duration claim) throws InterruptedException {
		NettyLoginRouter.Routes routes = new NettyLoginRouter.Routes() {
			@Override
			public Optional<NettyLoginRouter.Target> route(NettyLoginRouter.Login login) {
				return routing.apply(login);
			}

			@Override
			public void failed(NettyLoginRouter.Login login, NettyLoginRouter.Target target, String reason) {
				failures.add(reason);
			}
		};
		return listen(channel -> {
			channel.pipeline().addLast(NettyLoginRouter.HANDLER_NAME, new NettyLoginRouter(routes, undecided, claim));
			channel.pipeline().addLast(new ChannelInboundHandlerAdapter() {
				@Override
				public void channelRead(ChannelHandlerContext ctx, Object msg) {
					replayed.add(ByteBufUtil.getBytes((ByteBuf) msg));
					((ByteBuf) msg).release();
				}
			});
		});
	}

	private Channel listen(java.util.function.Consumer<SocketChannel> init) throws InterruptedException {
		ChannelHandler initializer = new ChannelInitializer<SocketChannel>() {
			@Override
			protected void initChannel(SocketChannel channel) {
				init.accept(channel);
			}
		};
		return new ServerBootstrap().group(group, group).channel(NioServerSocketChannel.class).childHandler(initializer).bind(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0)).sync().channel();
	}

	private java.util.concurrent.CompletableFuture<HolepunchConnection> connect(Channel proxy, Marker marker) {
		HolepunchRoute route = HolepunchRoute.at("proxy.test", 25565, (InetSocketAddress) proxy.localAddress());
		return new NioHolepunchClient().connect(new HolepunchRequest(route, 767, new HolepunchHandler() {
		}, HolepunchOptions.builder().marker(marker).build())).toCompletableFuture();
	}
}
