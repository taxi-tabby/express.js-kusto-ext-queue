import { types } from 'util';
import { toError } from './thrown';

/** PostgreSQL gives up at a few thousand levels. */
const MAX_DEPTH = 1000;

/** What no broker, or only one of them, can store: NUL characters and unpaired surrogates. */
const UNSTORABLE = /\0|\p{Surrogate}/u;

const HINTS = new Map([
    ['Date', 'an ISO string or a number'],
    ['bigint', 'a string'],
    ['Map', 'an object'],
    ['Set', 'a list'],
    ['Buffer', 'a base64 string, or the path of a file'],
    ['Uint8Array', 'a base64 string, or the path of a file'],
    ['undefined', 'null'],
]);

/** Where the problem is, seen from the value that was looked at, and what it is. */
interface Problem {
    path: string;
    text: string;
}

/**
 * Why a value would not come back unchanged after `JSON.stringify` and `JSON.parse`, or `null` if it would.
 * Fields that are `undefined` are fine, they are left out.
 */
export function jsonProblem(value: unknown, name: string): string | null {
    try {
        const problem = look(value, []);
        return problem && `${name}${shorten(problem.path)} ${problem.text}`;
    } catch (error) {
        return `${name} cannot be read: ${toError(error).message}`; // a getter, or a proxy
    }
}

function shorten(path: string): string {
    return path.length > 100 ? `${path.slice(0, 60)}…${path.slice(-30)}` : path;
}

function look(value: unknown, parents: object[]): Problem | null {
    if (value === null || typeof value === 'boolean') return null;
    if (typeof value === 'number') return Number.isFinite(value) ? null : lost(String(value));
    if (typeof value === 'string') {
        const text = textProblem(value);
        return text ? { path: '', text } : null;
    }
    if (typeof value === 'undefined') return lost('undefined');
    if (typeof value !== 'object') return lost(`a ${typeof value}`, typeof value);

    if (parents.includes(value)) return { path: '', text: 'is circular: it contains itself' };
    if (parents.length >= MAX_DEPTH) return { path: '', text: 'is nested too deeply' };
    parents.push(value);
    const problem = Array.isArray(value) ? lookAtList(value, parents) : lookAtObject(value, parents);
    parents.pop();
    return problem;
}

function lookAtList(list: unknown[], parents: object[]): Problem | null {
    for (let index = 0; index < list.length; index++) {
        const problem = look(list[index], parents);
        if (problem) return { ...problem, path: `[${index}]${problem.path}` };
    }
    return null;
}

function lookAtObject(value: object, parents: object[]): Problem | null {
    const prototype = Object.getPrototypeOf(value);
    // A plain object can come from another realm, so its prototype is any that has none itself.
    if (prototype !== null && Object.getPrototypeOf(prototype) !== null) {
        const kind = types.isDate(value) ? 'Date' : String(prototype.constructor?.name || 'class instance');
        return lost(`a ${kind}`, kind, 'a plain object');
    }
    for (const [key, item] of Object.entries(value)) {
        if (item === undefined) continue;
        const unusable = textProblem(key);
        if (unusable) return { path: '', text: `has a key that ${unusable}` };
        const problem = look(item, parents);
        if (problem) return { ...problem, path: `${/^[\w$]+$/.test(key) ? `.${key}` : `[${JSON.stringify(key)}]`}${problem.path}` };
    }
    return null;
}

function lost(what: string, kind = what, otherwise?: string): Problem {
    const hint = HINTS.get(kind) ?? otherwise;
    return { path: '', text: `is ${what}, which JSON cannot hold${hint ? `; use ${hint}` : ''}` };
}

/** Why a text cannot be stored, or `null`. */
export function textProblem(text: string): string | null {
    if (!UNSTORABLE.test(text)) return null;
    return text.includes('\0')
        ? 'contains a NUL character, which cannot be stored'
        : 'contains half of a character, which cannot be stored (cut in the middle of an emoji?)';
}
