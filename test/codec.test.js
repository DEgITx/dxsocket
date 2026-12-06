import { test } from 'node:test';
import assert from 'node:assert/strict';
import {
  decode, encode, encodeWithTail, hasBinary, prepareTail, utf8Length, validate,
} from '../src/shared/codec.js';
import { T } from '../src/shared/constants.js';
import { ProtocolError } from '../src/shared/errors.js';

test('text round trip', () => {
  const msg = [T.EVENT, 17, 'chat:message', { text: 'привет', n: [1, 2, null] }, 'x'];
  const enc = encode(msg);
  assert.equal(typeof enc, 'string');
  assert.equal(enc, '[2,17,"chat:message",{"text":"привет","n":[1,2,null]},"x"]');
  assert.deepEqual(decode(enc), msg);
});

test('binary round trip with nested placeholders', () => {
  const a = new Uint8Array([1, 2, 3]);
  const b = Buffer.from('hello');
  const msg = [T.REQUEST, 5, 'upload', { file: { data: a, meta: [b] } }, a.buffer];
  const enc = encode(msg);
  assert.ok(enc instanceof Uint8Array);
  assert.equal(enc[0], 0x01);
  const dec = decode(enc);
  assert.deepEqual([...dec[3].file.data], [1, 2, 3]);
  assert.equal(Buffer.from(dec[3].file.meta[0]).toString(), 'hello');
  assert.deepEqual([...dec[4]], [1, 2, 3]);
});

test('binary layout matches the spec', () => {
  const enc = encode([T.EVENT, 1, 'b', new Uint8Array([9, 8])]);
  const json = '[2,1,"b",{"$bin":0}]';
  const expected = Buffer.concat([
    Buffer.from([0x01, 0, 0, 0, json.length]),
    Buffer.from(json),
    Buffer.from([0, 0, 0, 2, 9, 8]),
  ]);
  assert.deepEqual(Buffer.from(enc), expected);
});

test('tail encoding equals full encoding', () => {
  const values = ['ev', { a: 1 }, [true]];
  assert.equal(encodeWithTail(T.EVENT, 42, prepareTail(values)), encode([T.EVENT, 42, ...values]));
  const bin = ['ev', new Uint8Array([1])];
  assert.deepEqual(
    Buffer.from(encodeWithTail(T.EVENT, 42, prepareTail(bin))),
    Buffer.from(encode([T.EVENT, 42, ...bin])),
  );
});

test('toJSON and Date are serialized like JSON.stringify', () => {
  const d = new Date(0);
  const enc = encode([T.EVENT, 1, 'd', { d }]);
  assert.equal(enc, `[2,1,"d",{"d":"${d.toJSON()}"}]`);
});

test('hasBinary', () => {
  assert.equal(hasBinary({ a: [1, { b: 'x' }] }), false);
  assert.equal(hasBinary({ a: [1, { b: new Uint16Array(1) }] }), true);
  assert.equal(hasBinary(new ArrayBuffer(1)), true);
});

test('placeholder objects in text messages stay plain objects', () => {
  const dec = decode('[2,1,"e",{"$bin":0}]');
  assert.deepEqual(dec[3], { $bin: 0 });
});

test('validation rejects malformed messages', () => {
  const bad = [
    '{}', '[]', '[99]', '[2,0,"e"]', '[2,1,""]', '[2,1.5,"e"]', '[3,1]', '[4,1,0]',
    '[6,-1]', '[7]', '[9,0]', '[0,[]]', '[11,1,1,{}]', 'nope', '[5]',
  ];
  for (const s of bad) assert.throws(() => decode(s), ProtocolError, s);
  assert.deepEqual(validate([T.ACK, 0]), [T.ACK, 0]);
  assert.deepEqual(validate([T.FAIL, 2, 1, { code: 'APP' }]), [T.FAIL, 2, 1, { code: 'APP' }]);
});

test('binary validation', () => {
  const ok = encode([T.EVENT, 1, 'b', new Uint8Array([1])]);
  // truncated
  assert.throws(() => decode(ok.subarray(0, ok.length - 1)), ProtocolError);
  // unknown format
  const wrong = Uint8Array.from(ok);
  wrong[0] = 2;
  assert.throws(() => decode(wrong), ProtocolError);
  // unreferenced attachment
  const extra = new Uint8Array(ok.length + 5);
  extra.set(ok);
  extra.set([0, 0, 0, 1, 7], ok.length);
  assert.throws(() => decode(extra), /not referenced/);
  // duplicated reference
  const json = '[2,1,"b",{"$bin":0},{"$bin":0}]';
  const dup = Buffer.concat([
    Buffer.from([1, 0, 0, 0, json.length]), Buffer.from(json), Buffer.from([0, 0, 0, 1, 7]),
  ]);
  assert.throws(() => decode(dup), /twice/);
  // out of range
  const json2 = '[2,1,"b",{"$bin":3}]';
  const oor = Buffer.concat([
    Buffer.from([1, 0, 0, 0, json2.length]), Buffer.from(json2), Buffer.from([0, 0, 0, 1, 7]),
  ]);
  assert.throws(() => decode(oor), /placeholder/);
});

test('utf8Length', () => {
  for (const s of ['', 'abc', 'привет', '😀x', '\ud800', 'aࠀb']) {
    assert.equal(utf8Length(s), Buffer.byteLength(s), JSON.stringify(s));
  }
});
