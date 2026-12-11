package pl.skidam.mcholepunch.internal.protocol;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.HexFormat;
import java.util.UUID;

import org.junit.jupiter.api.Test;

import pl.skidam.mcholepunch.Marker;

/**
 * Fixed wire values. A proxy and its backends may ship different mcholepunch versions, so a change
 * to any of these breaks routing between them. Never update an expected value to make a test pass.
 */
class HolepunchWireGoldenTest {
	private static final Marker AUTOMODPACK = Marker.derive("automodpack:holepunch-marker");
	/** The per-server marker AutoModpack's Velocity plugin derives for a backend named "lobby". */
	private static final Marker LOBBY = Marker.derive("automodpack-velocity:marker:lobby");

	@Test
	void markersDeriveToFixedBytes() {
		assertEquals("3bffee6de5610acd1036", AUTOMODPACK.hex());
		assertEquals("2a5b035017a485caa0b7", LOBBY.hex());
		assertEquals("1712f7cf8f1bf5e4fed3", Marker.DEFAULT.hex(), "the default marker v0.1.1 shipped as its marker hash");
	}

	@Test
	void markerUuidsHaveFixedBits() {
		assertEquals(UUID.fromString("5d5db125-dcb5-4e67-b920-b92f4c003039"), HolepunchMarker.create(AUTOMODPACK, 0, 12345));
		assertEquals(UUID.fromString("cefab92a-25e8-4565-9bd8-ccfb48000001"), HolepunchMarker.create(Marker.DEFAULT, 0, 1));
	}

	@Test
	void resealHasFixedBits() {
		UUID login = UUID.fromString("5d5db125-dcb5-4e67-b920-b92f4c003039");
		UUID resealed = HolepunchMarker.reseal(login, LOBBY).orElseThrow();
		assertEquals(UUID.fromString("4cf95c18-2e70-4697-a7e2-bd2f4c003039"), resealed);
		assertEquals(login, HolepunchMarker.reseal(resealed, AUTOMODPACK).orElseThrow());
	}

	@Test
	void claimProofHasFixedBytes() {
		assertEquals("444a8480", proof("5d5db125-dcb5-4e67-b920-b92f4c003039"));
		assertEquals("9d3eac78", proof("4cf95c18-2e70-4697-a7e2-bd2f4c003039"));
		assertEquals("0eb62fc4", proof("cefab92a-25e8-4565-9bd8-ccfb48000001"));
	}

	private static String proof(String uuid) {
		return HexFormat.of().formatHex(HolepunchMarker.claimProof(UUID.fromString(uuid)));
	}
}
