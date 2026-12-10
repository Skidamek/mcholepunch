package pl.skidam.mcholepunch.internal.protocol;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

import pl.skidam.mcholepunch.Marker;

public record HolepunchMarker(int protocolVersion, int flags, int nonce) {
	public static final int CURRENT_PROTOCOL_VERSION = 1;
	public static final int SUPPORTED_FLAGS = 0;
	public static final int CLAIM_PROOF_BYTES = 4;
	private static final byte[] MASK_DOMAIN = "mcholepunch:uuid-mask".getBytes(StandardCharsets.UTF_8);
	private static final byte[] CLAIM_DOMAIN = "mcholepunch:claim".getBytes(StandardCharsets.UTF_8);
	private static final int[] PAYLOAD_BIT_POSITIONS = payloadBitPositions();

	public HolepunchMarker {
		if (protocolVersion < 0 || protocolVersion > 255) {
			throw new IllegalArgumentException("protocolVersion must fit in one byte");
		}
		if (flags < 0 || flags > 255) {
			throw new IllegalArgumentException("flags must fit in one byte");
		}
		if ((flags & ~SUPPORTED_FLAGS) != 0) {
			// decode rejects flags this build does not speak, so creating such a marker would only
			// ship a login the peer refuses; fail here where the cause is local.
			throw new IllegalArgumentException("unsupported flags: " + flags);
		}
		if (nonce < 0 || nonce >= (1 << 26)) {
			throw new IllegalArgumentException("nonce must fit in 26 bits");
		}
	}

	public static UUID random(Marker marker) {
		return create(marker, 0, ThreadLocalRandom.current().nextInt(1 << 26));
	}

	/**
	 * Builds a marker UUID under the supplied marker. Two ends only recognize each other's logins
	 * when they share the marker, which is how one deployment keeps another integration's clients
	 * from claiming into its server.
	 */
	public static UUID create(Marker marker, int flags, int nonce) {
		byte[] constant = marker.bytes();
		HolepunchMarker fields = new HolepunchMarker(CURRENT_PROTOCOL_VERSION, flags, nonce);
		byte[] mask = nonceMask(nonce);
		long most = 0;
		long least = 0;
		// The table lists every writable UUID bit, version and variant fields excluded; the fields
		// below then stamp those two in place, so encode and decode share one layout definition.
		for (int index = 0; index < PAYLOAD_BIT_POSITIONS.length; index++) {
			int bit = PAYLOAD_BIT_POSITIONS[index];
			if (!payloadBit(constant, fields, mask, index)) {
				continue;
			}
			if (bit >= 64) {
				most |= 1L << (bit - 64);
			} else {
				least |= 1L << bit;
			}
		}
		most = (most & ~(0xFL << 12)) | (4L << 12);
		least = (least & ~(0x3L << 62)) | (0x2L << 62);
		return new UUID(most, least);
	}

	public static Optional<HolepunchMarker> decode(Marker marker, UUID uuid) {
		boolean[] payload = unmask(uuid);
		if (payload == null) return Optional.empty();
		byte[] constant = marker.bytes();
		for (int index = 0; index < 80; index++) {
			if (payload[index] != bit(constant, index)) {
				return Optional.empty();
			}
		}
		return Optional.of(new HolepunchMarker(byteValue(payload, 80), byteValue(payload, 88), intValue(payload, 96, 26)));
	}

	/** The marker a UUID is sealed under, whatever it is; empty when the UUID is no marker this build speaks. */
	public static Optional<Marker> markerOf(UUID uuid) {
		boolean[] payload = unmask(uuid);
		if (payload == null) return Optional.empty();
		byte[] constant = new byte[Marker.BYTES];
		for (int index = 0; index < 80; index++) {
			if (payload[index]) constant[index / 8] |= (byte) (0x80 >>> (index % 8));
		}
		return Optional.of(Marker.of(constant));
	}

	/** Re-seals a marker UUID under another marker, keeping its flags and nonce. */
	public static Optional<UUID> reseal(UUID uuid, Marker target) {
		boolean[] payload = unmask(uuid);
		if (payload == null) return Optional.empty();
		return Optional.of(create(target, byteValue(payload, 88), intValue(payload, 96, 26)));
	}

	/**
	 * The verify token a claiming server sends for a marker login. A relay that forwarded the login
	 * checks it before passing the client's bytes on, so a server that did not claim the login
	 * (vanilla answers with a random token or no encryption at all) never gets them.
	 */
	public static byte[] claimProof(UUID uuid) {
		MessageDigest digest = sha256();
		digest.update(CLAIM_DOMAIN);
		digest.update(ByteBuffer.allocate(16).putLong(uuid.getMostSignificantBits()).putLong(uuid.getLeastSignificantBits()).array());
		return Arrays.copyOf(digest.digest(), CLAIM_PROOF_BYTES);
	}

	private static boolean[] unmask(UUID uuid) {
		if (uuid == null || uuid.version() != 4 || uuid.variant() != 2) {
			return null;
		}
		boolean[] payload = new boolean[122];
		for (int index = 0; index < PAYLOAD_BIT_POSITIONS.length; index++) {
			int bit = PAYLOAD_BIT_POSITIONS[index];
			payload[index] = bit >= 64 ? ((uuid.getMostSignificantBits() >>> (bit - 64)) & 1L) != 0 : ((uuid.getLeastSignificantBits() >>> bit) & 1L) != 0;
		}
		byte[] mask = nonceMask(intValue(payload, 96, 26));
		for (int index = 0; index < 96; index++) {
			payload[index] ^= bit(mask, index);
		}
		if (byteValue(payload, 80) != CURRENT_PROTOCOL_VERSION || (byteValue(payload, 88) & ~SUPPORTED_FLAGS) != 0) {
			return null;
		}
		return payload;
	}

	private static boolean payloadBit(byte[] constant, HolepunchMarker marker, byte[] mask, int index) {
		boolean value;
		if (index < 80) {
			value = bit(constant, index);
		} else if (index < 88) {
			value = ((marker.protocolVersion >>> (87 - index)) & 1) != 0;
		} else if (index < 96) {
			value = ((marker.flags >>> (95 - index)) & 1) != 0;
		} else {
			return ((marker.nonce >>> (121 - index)) & 1) != 0;
		}
		return value ^ bit(mask, index);
	}

	private static boolean bit(byte[] bytes, int index) {
		return ((bytes[index / 8] >>> (7 - index % 8)) & 1) != 0;
	}

	private static int byteValue(boolean[] payload, int offset) {
		int result = 0;
		for (int index = 0; index < 8; index++) {
			result = (result << 1) | (payload[offset + index] ? 1 : 0);
		}
		return result;
	}

	private static int intValue(boolean[] payload, int offset, int length) {
		int result = 0;
		for (int index = 0; index < length; index++) {
			result = (result << 1) | (payload[offset + index] ? 1 : 0);
		}
		return result;
	}

	private static int[] payloadBitPositions() {
		int[] positions = new int[122];
		int index = 0;
		for (int bit = 127; bit >= 0; bit--) {
			if (bit == 76 || bit == 77 || bit == 78 || bit == 79 || bit == 62 || bit == 63) {
				continue;
			}
			positions[index++] = bit;
		}
		return positions;
	}

	private static byte[] nonceMask(int nonce) {
		MessageDigest digest = sha256();
		digest.update(MASK_DOMAIN);
		digest.update((byte) (nonce >>> 24));
		digest.update((byte) (nonce >>> 16));
		digest.update((byte) (nonce >>> 8));
		digest.update((byte) nonce);
		return digest.digest();
	}

	private static MessageDigest sha256() {
		try {
			return MessageDigest.getInstance("SHA-256");
		} catch (NoSuchAlgorithmException exception) {
			throw new IllegalStateException("SHA-256 is missing from the JRE", exception);
		}
	}
}
