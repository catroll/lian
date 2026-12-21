import numbers

ALPHABET = '0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ'
ALPHABET_SIZE = len(ALPHABET)


# -----------------------------------------------------------------------------
def bytes_to_int(data):
    result = 0
    for b in bytearray(data):
        result = result * 256 + b
    return result


def int_to_bytes(value, length):
    # int.to_bytes(length, byteorder, *, signed=False)
    result = []
    for i in range(0, length):
        result.append(value >> (i * 8) & 0xFF)
    result.reverse()
    return result


# -----------------------------------------------------------------------------


def encode_int(number):
    if not isinstance(number, numbers.Integral):
        raise TypeError('number must be an integer')
    if number < 0:
        raise ValueError('number must not be negative')
    if number < ALPHABET_SIZE:
        return ALPHABET[number]
    s = list()
    while number > 0:
        number, n = divmod(number, ALPHABET_SIZE)
        s.append(ALPHABET[n])
    s.reverse()
    return ''.join(s)


def decode_int(encoded):
    result = 0
    encoded_len = len(encoded)
    for i, char in enumerate(encoded):
        result += ALPHABET.index(char) * ALPHABET_SIZE ** (encoded_len - (i + 1))
    return result


def encode_bytes(b):
    data = bytearray(b)
    leading_zeros = 0
    for byte in data:
        if byte != 0:
            break
        leading_zeros += 1
    encoded = encode_int(bytes_to_int(data))
    if leading_zeros:
        return '_%s_%s' % (encode_int(leading_zeros), encoded)
    return encoded


def decode_bytes(encoded):
    leading_zeros = 0
    if encoded.startswith('_'):
        _, count, encoded = encoded.split('_', 2)
        leading_zeros = decode_int(count)
    _int = decode_int(encoded)
    _bytes = bytearray()
    while _int > 0:
        _bytes.append(_int & 0xFF)
        _int //= 256
    _bytes.reverse()
    if leading_zeros:
        _bytes = bytearray(leading_zeros) + _bytes
    return bytes(_bytes)


def encode(u):
    _bytes = u.encode('utf-8')
    return encode_bytes(_bytes)


def decode(encoded):
    _bytes = decode_bytes(encoded)
    return _bytes.decode('utf-8')


def __test():
    s = '我是中国人，我爱中国'
    # print('original: ' + s)
    encoded = encode(s)
    # print(' encoded: ' + encoded)
    decoded = decode(encoded)
    # print(' decoded: ' + decoded)
    # assert decoded == s, '---> Error!!!'
    # print('---> OK')


if __name__ == "__main__":
    import time

    started = time.time()
    for _ in range(100000):
        __test()
    print(time.time() - started)
