package pl.skidam.mcholepunch.internal.protocol;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.ByteBuffer;
import java.util.UUID;

import org.junit.jupiter.api.Test;

import pl.skidam.mcholepunch.Marker;

class LoginPeekTest {
	@Test
	void peeksALoginWithoutConsumingIt() throws Exception {
		UUID marker = HolepunchMarker.create(Marker.DEFAULT, 0, 7);
		ByteBuffer handshake = LoginCodec.handshake(767, "play.example", 25565);
		ByteBuffer loginStart = LoginCodec.loginStart("Steve", marker);
		ByteBuffer stream = ByteBuffer.allocate(handshake.remaining() + loginStart.remaining() + 3);
		int handshakeEnd = handshake.remaining();
		stream.put(handshake).put(loginStart).put(new byte[]{1, 2, 3}).flip();

		for (int cut = 0; cut < stream.limit() - 3; cut++) {
			assertEquals(LoginPeek.Status.NEED_MORE, LoginPeek.peek(stream.duplicate().limit(cut)).status(), "cut at " + cut);
		}
		LoginPeek peek = LoginPeek.peek(stream);
		assertEquals(LoginPeek.Status.LOGIN, peek.status());
		assertEquals(0, stream.position());
		assertEquals("play.example", peek.handshake().host());
		assertEquals(25565, peek.handshake().port());
		assertEquals(767, peek.handshake().protocolVersion());
		assertEquals(marker, peek.loginStart().profileId());
		assertEquals(handshakeEnd, peek.handshakeEnd());
		assertEquals(stream.limit() - 3, peek.end());
	}

	@Test
	void leavesEverythingElseAlone() throws Exception {
		assertEquals(LoginPeek.Status.NOT_LOGIN, LoginPeek.peek(ByteBuffer.wrap(new byte[]{(byte) 0xFE, 0x01})).status(), "legacy ping");
		ByteBuffer status = ByteBuffer.wrap(new byte[]{6, 0, 0, 1, 'a', 0, 1, 1});
		assertEquals(LoginPeek.Status.NOT_LOGIN, LoginPeek.peek(status).status(), "status handshake");
		ByteBuffer handshake = LoginCodec.handshake(758, "a", 1);
		ByteBuffer stream = ByteBuffer.allocate(64).put(handshake).put(new byte[]{7, 0, 5, 'S', 't', 'e', 'v', 'e'}).flip();
		assertEquals(LoginPeek.Status.NOT_LOGIN, LoginPeek.peek(stream).status(), "a Login Start without a profile id");
		assertEquals(LoginPeek.Status.NOT_LOGIN, LoginPeek.peek(ByteBuffer.wrap(new byte[]{(byte) 0x80, (byte) 0x80, 0x01})).status(), "oversized frame");
	}
}
