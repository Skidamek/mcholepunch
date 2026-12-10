package pl.skidam.mcholepunch.internal.protocol;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Optional;
import java.util.UUID;

import org.junit.jupiter.api.Test;

import pl.skidam.mcholepunch.Marker;

class HolepunchMarkerTest {
	private static final Marker CUSTOM = Marker.derive("test:custom");

	@Test
	void roundTripsAndRetainsRfcBits() {
		UUID uuid = HolepunchMarker.create(Marker.DEFAULT, 0, 123456);
		Optional<HolepunchMarker> decoded = HolepunchMarker.decode(Marker.DEFAULT, uuid);
		assertTrue(decoded.isPresent());
		assertEquals(1, decoded.get().protocolVersion());
		assertEquals(123456, decoded.get().nonce());
		assertEquals(4, uuid.version());
		assertEquals(2, uuid.variant());
	}

	@Test
	void masksFixedPrefixWithNonce() {
		assertNotEquals(HolepunchMarker.create(Marker.DEFAULT, 0, 0).getMostSignificantBits(), HolepunchMarker.create(Marker.DEFAULT, 0, 1).getMostSignificantBits());
	}

	@Test
	void rejectsWrongMarker() {
		assertTrue(HolepunchMarker.decode(Marker.DEFAULT, UUID.randomUUID()).isEmpty());
	}

	@Test
	void rejectsFlagsItsOwnDecoderWouldReject() {
		assertThrows(IllegalArgumentException.class, () -> HolepunchMarker.create(Marker.DEFAULT, 1, 0));
		assertThrows(IllegalArgumentException.class, () -> new HolepunchMarker(1, 1, 0));
	}

	@Test
	void separatesMarkers() {
		UUID uuid = HolepunchMarker.create(CUSTOM, 0, 999);
		assertEquals(999, HolepunchMarker.decode(CUSTOM, uuid).orElseThrow().nonce());
		assertTrue(HolepunchMarker.decode(Marker.DEFAULT, uuid).isEmpty());
		assertTrue(HolepunchMarker.decode(CUSTOM, HolepunchMarker.create(Marker.DEFAULT, 0, 999)).isEmpty());
	}

	@Test
	void readsAndResealsTheMarker() {
		UUID uuid = HolepunchMarker.create(CUSTOM, 0, 4242);
		assertEquals(CUSTOM, HolepunchMarker.markerOf(uuid).orElseThrow());
		UUID resealed = HolepunchMarker.reseal(uuid, Marker.DEFAULT).orElseThrow();
		assertEquals(HolepunchMarker.create(Marker.DEFAULT, 0, 4242), resealed, "a reseal keeps the nonce");
		assertEquals(Marker.DEFAULT, HolepunchMarker.markerOf(resealed).orElseThrow());
		assertTrue(HolepunchMarker.reseal(new UUID(0, 0), Marker.DEFAULT).isEmpty());
	}

	@Test
	void claimProofIsBoundToTheProfileId() {
		UUID uuid = HolepunchMarker.create(Marker.DEFAULT, 0, 1);
		assertEquals(HolepunchMarker.CLAIM_PROOF_BYTES, HolepunchMarker.claimProof(uuid).length);
		assertArrayEquals(HolepunchMarker.claimProof(uuid), HolepunchMarker.claimProof(uuid));
		assertFalse(java.util.Arrays.equals(HolepunchMarker.claimProof(uuid), HolepunchMarker.claimProof(HolepunchMarker.create(Marker.DEFAULT, 0, 2))));
	}
}
