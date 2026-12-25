import { runInNewContext } from 'vm';
import { jsonProblem } from '../src/json';

class User {
    name = 'kim';
}
const circular: Record<string, unknown> = { items: [{}] };
(circular.items as Record<string, unknown>[])[0].back = circular;
const unreadable = {
    get value() {
        throw new Error('no session');
    },
};
let deep: unknown = 'bottom';
for (let i = 0; i < 5000; i++) deep = [deep];

test.each<[string, unknown]>([
    ['null', null],
    ['false', false],
    ['zero', 0],
    ['a long number', 0.1 + 0.2],
    ['empty text', ''],
    ['emoji', 'ok 👍'],
    ['a list', [1, 'a', null, [true]]],
    ['nested objects', { user: { id: 1, tags: ['x'] }, note: null }],
    ['a missing field', { a: undefined, b: 1 }],
    ['an object without a prototype', Object.assign(Object.create(null), { a: 1 })],
    ['an object of another realm', runInNewContext('({ list: [{ a: 1 }] })')],
    ['the same object twice', [circular.none ?? { a: 1 }, { a: 1 }]],
])('accepts %s', (_what, value) => {
    expect(jsonProblem(value, 'data')).toBeNull();
});

test('accepts one object in two places, which is not a circle', () => {
    const address = { city: 'Seoul' };
    expect(jsonProblem({ from: address, to: address }, 'data')).toBeNull();
});

test.each<[string, unknown, RegExp]>([
    ['a Date', { items: [{}, { when: new Date() }] }, /^data\.items\[1\]\.when is a Date\b.*ISO/],
    ['a bigint', { total: 1n }, /^data\.total is a bigint\b/],
    ['a Map', { m: new Map() }, /^data\.m is a Map\b/],
    ['a Buffer', { file: Buffer.from('x') }, /^data\.file is a Buffer\b.*base64/],
    ['a class instance', { user: new User() }, /^data\.user is a User\b.*plain object/],
    ['a class with the name of a method', new (class toString {})(), /^data is a toString, which JSON cannot hold; use a plain object$/],
    ['a function', { done: () => 1 }, /^data\.done is a function\b/],
    ['a symbol', [Symbol('x')], /^data\[0\] is a symbol\b/],
    ['NaN', { n: NaN }, /^data\.n is NaN\b/],
    ['Infinity', -Infinity, /^data is -Infinity\b/],
    ['a gap in a list', [1, undefined], /^data\[1\] is undefined\b.*null/],
    ['undefined itself', undefined, /^data is undefined\b/],
    ['a circle', circular, /^data\.items\[0\]\.back .*circular/],
    ['a NUL character', { text: 'a\0b' }, /^data\.text .*NUL/],
    ['half an emoji', { title: 'ok 👍'.slice(0, 4) }, /^data\.title .*half .*emoji/],
    ['a NUL character in a key', { 'a\0b': 1 }, /^data .*key.*NUL/],
    ['a key that needs quotes', { 'first name': 1n }, /^data\["first name"\] is a bigint\b/],
    ['too many levels, without the whole path', deep, /^data\[0\].{10,120} is nested too deeply$/],
    ['something that cannot be read', { nested: unreadable }, /^data .*no session/],
])('explains %s', (_what, value, message) => {
    expect(jsonProblem(value, 'data')).toMatch(message);
});

test('says so when it is the result', () => {
    expect(jsonProblem({ when: new Date() }, 'result')).toMatch(/^result\.when is a Date/);
});
