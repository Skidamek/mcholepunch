package pl.skidam.mcholepunch;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.Executor;
import java.util.concurrent.ForkJoinPool;

import pl.skidam.mcholepunch.internal.Usernames;
import pl.skidam.mcholepunch.internal.protocol.TransportFrame;

public final class HolepunchOptions {
	public static final Duration DEFAULT_CONNECT_TIMEOUT = Duration.ofSeconds(10);
	public static final Duration DEFAULT_NEGOTIATION_TIMEOUT = Duration.ofSeconds(10);
	/** Default send-side transport frame cap (256 KiB). */
	public static final int DEFAULT_MAXIMUM_FRAME_BYTES = TransportFrame.DEFAULT_MAX_FRAME_BYTES;
	/** Protocol ceiling for a single transport frame (2 MiB, matching the vanilla login frame cap). */
	public static final int MAX_FRAME_BYTES = TransportFrame.MAX_FRAME_BYTES;
	/**
	 * Forge 1.17+ / NeoForge ClientIntention hostname extra. `ConnectionType.forVersionFlag` treats
	 * a host that contains this as MODDED with FML protocol 3. It lives here because appending it
	 * to the configured host is how a client shapes its own handshake; the library itself never
	 * inspects the value.
	 */
	public static final String FORGE_FML3_HANDSHAKE_HOST_SUFFIX = "\u0000FML3\u0000";

	private final String username;
	private final String handshakeHostSuffix;
	private final Duration connectTimeout;
	private final Duration negotiationTimeout;
	private final Executor callbackExecutor;
	private final Marker marker;
	private final int maximumFrameBytes;

	private HolepunchOptions(Builder builder) {
		username = builder.username;
		handshakeHostSuffix = builder.handshakeHostSuffix;
		connectTimeout = builder.connectTimeout;
		negotiationTimeout = builder.negotiationTimeout;
		callbackExecutor = builder.callbackExecutor;
		marker = builder.marker;
		maximumFrameBytes = builder.maximumFrameBytes;
	}

	public static Builder builder() {
		return new Builder();
	}

	public String username() {
		return username;
	}

	public String handshakeHostSuffix() {
		return handshakeHostSuffix;
	}

	public Duration connectTimeout() {
		return connectTimeout;
	}

	public Duration negotiationTimeout() {
		return negotiationTimeout;
	}

	public Executor callbackExecutor() {
		return callbackExecutor;
	}

	/**
	 * The marker this client seals its login under. The server, or the relay in front of it, must
	 * know the same marker or the login is replayed to vanilla.
	 */
	public Marker marker() {
		return marker;
	}

	/**
	 * Send-side transport frame cap. A write above this is split into frames the peer will accept.
	 * The default is {@link #DEFAULT_MAXIMUM_FRAME_BYTES}; the protocol ceiling is
	 * {@link #MAX_FRAME_BYTES} (the vanilla login frame cap). The peer's reader accepts up to the
	 * ceiling, so this is a local memory/latency choice, not a wire change.
	 */
	public int maximumFrameBytes() {
		return maximumFrameBytes;
	}

	public static final class Builder {
		private String username;
		private String handshakeHostSuffix = "";
		private Duration connectTimeout = DEFAULT_CONNECT_TIMEOUT;
		private Duration negotiationTimeout = DEFAULT_NEGOTIATION_TIMEOUT;
		private Executor callbackExecutor = ForkJoinPool.commonPool();
		private Marker marker = Marker.DEFAULT;
		private int maximumFrameBytes = DEFAULT_MAXIMUM_FRAME_BYTES;

		public Builder username(String username) {
			this.username = Objects.requireNonNull(username, "username");
			return this;
		}

		public Builder handshakeHostSuffix(String suffix) {
			handshakeHostSuffix = Objects.requireNonNull(suffix, "handshakeHostSuffix");
			return this;
		}

		public Builder connectTimeout(Duration timeout) {
			connectTimeout = positive(timeout, "connectTimeout");
			return this;
		}

		public Builder negotiationTimeout(Duration timeout) {
			negotiationTimeout = positive(timeout, "negotiationTimeout");
			return this;
		}

		public Builder callbackExecutor(Executor executor) {
			callbackExecutor = Objects.requireNonNull(executor, "executor");
			return this;
		}

		public Builder marker(Marker marker) {
			this.marker = Objects.requireNonNull(marker, "marker");
			return this;
		}

		/**
		 * Sets the send-side transport frame cap. Values above zero and at most
		 * {@link HolepunchOptions#MAX_FRAME_BYTES} are accepted; writes above the cap are split, so
		 * the stream is unchanged. Lower values bound the per-frame buffer; the default is 256 KiB.
		 */
		public Builder maximumFrameBytes(int maximumFrameBytes) {
			if (maximumFrameBytes < 1 || maximumFrameBytes > MAX_FRAME_BYTES) {
				throw new IllegalArgumentException("maximumFrameBytes must be between 1 and " + MAX_FRAME_BYTES);
			}
			this.maximumFrameBytes = maximumFrameBytes;
			return this;
		}

		public HolepunchOptions build() {
			if (username != null && !Usernames.isValid(username)) {
				throw new IllegalArgumentException("username must be a valid Minecraft username");
			}
			return new HolepunchOptions(this);
		}

		private static Duration positive(Duration value, String name) {
			Objects.requireNonNull(value, name);
			if (value.isZero() || value.isNegative()) {
				throw new IllegalArgumentException(name + " must be positive");
			}
			return value;
		}
	}
}
