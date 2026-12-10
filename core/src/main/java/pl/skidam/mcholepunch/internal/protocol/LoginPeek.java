package pl.skidam.mcholepunch.internal.protocol;

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;

/**
 * Reads the handshake and Login Start off the front of a raw client stream without consuming it,
 * so a relay can route the login and still replay every byte untouched when it is not one.
 */
public record LoginPeek(Status status, LoginCodec.Handshake handshake, int handshakeEnd, LoginCodec.LoginStart loginStart, int end) {
	/** A marker login's handshake and Login Start are a few hundred bytes; anything larger is someone else's. */
	public static final int MAX_FRAME_BYTES = 4096;
	private static final LoginPeek NEED_MORE = new LoginPeek(Status.NEED_MORE, null, 0, null, 0);
	private static final LoginPeek NOT_LOGIN = new LoginPeek(Status.NOT_LOGIN, null, 0, null, 0);
	private static final int LEGACY_PING = 0xFE;

	public enum Status {
		NEED_MORE, NOT_LOGIN, LOGIN
	}

	public static LoginPeek peek(ByteBuffer stream) {
		ByteBuffer input = stream.duplicate();
		int start = input.position();
		if (!input.hasRemaining()) return NEED_MORE;
		if ((input.get(start) & 0xff) == LEGACY_PING) return NOT_LOGIN;
		try {
			ByteBuffer handshakeFrame = frame(input);
			if (handshakeFrame == null) return NEED_MORE;
			LoginCodec.Handshake handshake = LoginCodec.readHandshake(handshakeFrame);
			if (!handshake.login()) return NOT_LOGIN;
			int handshakeEnd = input.position() - start;
			ByteBuffer loginFrame = frame(input);
			if (loginFrame == null) return NEED_MORE;
			return new LoginPeek(Status.LOGIN, handshake, handshakeEnd, LoginCodec.readLoginStart(loginFrame), input.position() - start);
		} catch (IOException exception) {
			return NOT_LOGIN;
		}
	}

	private static ByteBuffer frame(ByteBuffer input) throws IOException {
		int length;
		try {
			length = VarInts.read(input);
		} catch (EOFException exception) {
			return null;
		}
		if (length <= 0 || length > MAX_FRAME_BYTES) throw new IOException("frame is not a login frame");
		if (input.remaining() < length) return null;
		ByteBuffer frame = input.slice();
		frame.limit(length);
		input.position(input.position() + length);
		return frame;
	}
}
