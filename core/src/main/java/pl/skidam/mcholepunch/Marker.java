package pl.skidam.mcholepunch;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Objects;

/**
 * The 80-bit routing value a holepunch login hides in its profile id. A server only claims logins
 * sealed under its own marker and replays every other login to vanilla, so a marker decides where
 * a login goes; it is not a secret.
 */
public final class Marker {
	public static final int BYTES = 10;
	/** The marker both ends use when no integration picks its own. */
	public static final Marker DEFAULT = derive("mcholepunch:marker-hash");

	private final byte[] bytes;

	private Marker(byte[] bytes) {
		this.bytes = bytes;
	}

	public static Marker of(byte[] bytes) {
		if (bytes == null || bytes.length != BYTES) {
			throw new IllegalArgumentException("a marker is exactly " + BYTES + " bytes");
		}
		return new Marker(bytes.clone());
	}

	/** The first 80 bits of SHA-256 over the UTF-8 label, so each integration can name its own marker. */
	public static Marker derive(String label) {
		Objects.requireNonNull(label, "label");
		try {
			return new Marker(Arrays.copyOf(MessageDigest.getInstance("SHA-256").digest(label.getBytes(StandardCharsets.UTF_8)), BYTES));
		} catch (NoSuchAlgorithmException exception) {
			throw new IllegalStateException("SHA-256 is missing from the JRE", exception);
		}
	}

	public static Marker fromHex(String hex) {
		Objects.requireNonNull(hex, "hex");
		return of(HexFormat.of().parseHex(hex));
	}

	public byte[] bytes() {
		return bytes.clone();
	}

	public String hex() {
		return HexFormat.of().formatHex(bytes);
	}

	@Override
	public boolean equals(Object other) {
		return other instanceof Marker marker && Arrays.equals(bytes, marker.bytes);
	}

	@Override
	public int hashCode() {
		return Arrays.hashCode(bytes);
	}

	@Override
	public String toString() {
		return hex();
	}
}
