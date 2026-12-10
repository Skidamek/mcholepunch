package pl.skidam.mcholepunch;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

import pl.skidam.mcholepunch.internal.protocol.TransportFrame;

class HolepunchOptionsTest {
	@Test
	void markerDefaultsAndValidates() {
		assertEquals(Marker.DEFAULT, HolepunchOptions.builder().build().marker());
		byte[] bytes = {(byte) 0xA5, 0x5A, (byte) 0xC3, 0x3C, (byte) 0x96, 0x69, (byte) 0x7E, (byte) 0x87, 0x11, (byte) 0xEE};
		Marker marker = Marker.of(bytes);
		bytes[0] = 0;
		assertEquals("a55ac33c96697e8711ee", marker.hex(), "a marker must copy, not alias, the caller's array");
		assertEquals(marker, Marker.fromHex("a55ac33c96697e8711ee"));
		assertEquals(marker, HolepunchOptions.builder().marker(marker).build().marker());
		assertEquals(Marker.derive("mcholepunch:marker-hash"), Marker.DEFAULT);
		assertThrows(IllegalArgumentException.class, () -> Marker.of(null));
		assertThrows(IllegalArgumentException.class, () -> Marker.of(new byte[9]));
		assertThrows(IllegalArgumentException.class, () -> Marker.fromHex("zz"));
		assertThrows(NullPointerException.class, () -> HolepunchOptions.builder().marker(null));
	}

	@Test
	void frameCapDefaultsToTheSafeSendSizeAndStaysUnderTheProtocolCeiling() {
		assertEquals(HolepunchOptions.DEFAULT_MAXIMUM_FRAME_BYTES, HolepunchOptions.builder().build().maximumFrameBytes());
		assertEquals(TransportFrame.DEFAULT_MAX_FRAME_BYTES, HolepunchOptions.DEFAULT_MAXIMUM_FRAME_BYTES);
		assertEquals(TransportFrame.MAX_FRAME_BYTES, HolepunchOptions.MAX_FRAME_BYTES);
		assertEquals(64 * 1024, HolepunchOptions.builder().maximumFrameBytes(64 * 1024).build().maximumFrameBytes());
		assertThrows(IllegalArgumentException.class, () -> HolepunchOptions.builder().maximumFrameBytes(0));
		assertThrows(IllegalArgumentException.class, () -> HolepunchOptions.builder().maximumFrameBytes(HolepunchOptions.MAX_FRAME_BYTES + 1));
	}

	@Test
	void failureRequiresNonNullKind() {
		assertThrows(NullPointerException.class, () -> new HolepunchFailure(null, "missing kind"));
		assertThrows(NullPointerException.class, () -> new HolepunchFailure(null, "missing kind", new RuntimeException()));
	}
}
