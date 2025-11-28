import unittest
from protocol import encode_message, decode_messages

class TestProtocol(unittest.TestCase):
    def test_encode_decode(self):
        obj = {'type':'msg','from':'a','text':'hello'}
        b = encode_message(obj)
        msgs, rem = decode_messages(b)
        self.assertEqual(len(msgs), 1)
        self.assertEqual(msgs[0], obj)
        self.assertEqual(rem, b'')

    def test_partial(self):
        obj1 = {'type':'msg','text':'one'}
        obj2 = {'type':'msg','text':'two'}
        b1 = encode_message(obj1)
        b2 = encode_message(obj2)
        part = b2[:5]
        combined = b1 + part
        msgs, rem = decode_messages(combined)
        self.assertEqual(len(msgs), 1)
        self.assertEqual(msgs[0], obj1)
        self.assertEqual(rem, part)

if __name__ == '__main__':
    unittest.main()
