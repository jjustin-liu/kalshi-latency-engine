from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import padding, rsa

from kalshi_speed.kalshi.client import KalshiAuth


def test_headers_shape_and_signature_verifies():
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    auth = KalshiAuth("my-key-id", key)
    h = auth.headers("GET", "/trade-api/v2/portfolio/balance")

    assert h["KALSHI-ACCESS-KEY"] == "my-key-id"
    ts = h["KALSHI-ACCESS-TIMESTAMP"]
    assert ts.isdigit() and len(ts) == 13  # milliseconds

    import base64
    msg = f"{ts}GET/trade-api/v2/portfolio/balance".encode()
    key.public_key().verify(
        base64.b64decode(h["KALSHI-ACCESS-SIGNATURE"]),
        msg,
        padding.PSS(mgf=padding.MGF1(hashes.SHA256()), salt_length=padding.PSS.DIGEST_LENGTH),
        hashes.SHA256(),
    )  # raises on mismatch


def test_method_uppercased_in_signature():
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    auth = KalshiAuth("k", key)
    h = auth.headers("post", "/trade-api/v2/portfolio/events/orders")
    import base64
    msg = f"{h['KALSHI-ACCESS-TIMESTAMP']}POST/trade-api/v2/portfolio/events/orders".encode()
    key.public_key().verify(
        base64.b64decode(h["KALSHI-ACCESS-SIGNATURE"]), msg,
        padding.PSS(mgf=padding.MGF1(hashes.SHA256()), salt_length=padding.PSS.DIGEST_LENGTH),
        hashes.SHA256(),
    )
