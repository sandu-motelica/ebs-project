import random


FIELD_SCHEMAS = {
    "company": {
        "type": "string",
        "domain": sorted(
            ["Google", "Apple", "Microsoft", "Amazon", "Meta", "Tesla", "Netflix"]
        ),
    },
    "date": {
        "type": "string",
        "domain": ["1.01.2026", "8.03.2026", "25.06.2026", "14.09.2026", "20.11.2026"],
    },
    "value": {"type": "numeric", "scale": 100, "range": (1000, 20000)},
    "drop": {"type": "numeric", "scale": 100, "range": (0, 3000)},
    "variation": {"type": "numeric", "scale": 100, "range": (10, 90)},
}

OUT_MIN = 0
OUT_MAX = 2**31 - 1


class OrderPreservingCipher:
    def __init__(self, key, in_range, out_range=(OUT_MIN, OUT_MAX)):
        self.key = key
        self.in_min, self.in_max = in_range
        self.out_min, self.out_max = out_range
        self._encrypt_cache = {}

    def encrypt(self, plaintext):
        if plaintext in self._encrypt_cache:
            return self._encrypt_cache[plaintext]
        ct = self._encrypt_rec(
            plaintext, self.in_min, self.in_max, self.out_min, self.out_max
        )
        self._encrypt_cache[plaintext] = ct
        return ct

    def _encrypt_rec(self, pt, in_lo, in_hi, out_lo, out_hi):
        if in_lo == in_hi:
            rng = random.Random(f"{self.key}:{in_lo}")
            return rng.randint(out_lo, out_hi)

        in_mid = (in_lo + in_hi) // 2
        left_count = in_mid - in_lo
        right_count = in_hi - in_mid

        rng = random.Random(f"{self.key}:{in_lo}:{in_hi}")
        out_mid = rng.randint(out_lo + left_count, out_hi - right_count)

        if pt <= in_mid:
            return self._encrypt_rec(pt, in_lo, in_mid, out_lo, out_mid)
        return self._encrypt_rec(pt, in_mid + 1, in_hi, out_mid + 1, out_hi)

    def decrypt(self, ciphertext):
        lo, hi = self.in_min, self.in_max
        while lo < hi:
            mid = (lo + hi) // 2
            if self.encrypt(mid) < ciphertext:
                lo = mid + 1
            else:
                hi = mid
        return lo


class FieldEncryptor:
    def __init__(self, key):
        self.key = key
        self.ciphers = {}
        self.string_to_index = {}
        self.index_to_string = {}

        for field_name, schema in FIELD_SCHEMAS.items():
            cipher_key = f"{key}:{field_name}"
            if schema["type"] == "string":
                domain = schema["domain"]
                self.string_to_index[field_name] = {
                    val: i + 1 for i, val in enumerate(domain)
                }
                self.index_to_string[field_name] = {
                    i + 1: val for i, val in enumerate(domain)
                }
                self.ciphers[field_name] = OrderPreservingCipher(
                    cipher_key, (1, len(domain))
                )
            else:
                self.ciphers[field_name] = OrderPreservingCipher(
                    cipher_key, schema["range"]
                )

    def encrypt_value(self, field_name, value):
        schema = FIELD_SCHEMAS[field_name]
        cipher = self.ciphers[field_name]

        if schema["type"] == "string":
            index = self.string_to_index[field_name][value]
            return cipher.encrypt(index)

        int_val = int(round(value * schema["scale"]))
        lo, hi = schema["range"]
        int_val = max(lo, min(hi, int_val))
        return cipher.encrypt(int_val)

    def decrypt_value(self, field_name, ciphertext):
        schema = FIELD_SCHEMAS[field_name]
        cipher = self.ciphers[field_name]

        if schema["type"] == "string":
            index = cipher.decrypt(ciphertext)
            return self.index_to_string[field_name][index]

        int_val = cipher.decrypt(ciphertext)
        return int_val / schema["scale"]

    def encrypt_publication(self, publication):
        return {
            field: self.encrypt_value(field, value)
            for field, value in publication.items()
        }

    def decrypt_publication(self, encrypted_publication):
        return {
            field: self.decrypt_value(field, ciphertext)
            for field, ciphertext in encrypted_publication.items()
        }

    def encrypt_subscription(self, conditions):
        return [
            (field, op, self.encrypt_value(field, value))
            for field, op, value in conditions
        ]
