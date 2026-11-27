// The fixture API that the generated bindings in src/protocol.rs are tested
// against. peer.mjs implements it in JS.

import type { RpcTarget } from "capnweb";

/** Any JSON value; passed as a `Value`. */
export type JsonValue = null | boolean | number | string | JsonValue[] | { [key: string]: JsonValue };

export type Level = "low" | "high";

/** A union tagged by a string. */
export type Shape =
	| { kind: "circle"; radius: number }
	| { kind: "square"; side: number; label?: string }
	| { kind: "point" | "dot" };

/** A generic union tagged by a boolean. */
export type Outcome<T> = { ok: true; value: T } | { ok: false; error: string; code?: number };

/** A union of an object and a literal. */
export type Source = { profile: string } | "defaults";

/** A union of tuples. */
export type Op = readonly ["set", string, JsonValue] | readonly ["delete", string];

export interface Base {
	id: string;
}

/** Data with a field of each kind. */
export interface Item extends Base {
	name: string;
	count: number;
	done: boolean;
	tags: string[];
	note?: string;
	parent: string | null;
	counts: Record<string, number>;
	level: Level;
	data: Uint8Array;
	extra: JsonValue;
	opaque: Opaque;
}

/** A field of each JS type the crate has its own type for. */
export interface JsTypes {
	big: bigint;
	at: Date;
	pattern: RegExp;
	url: URL;
	error: Error;
	scores: Map<string, number>;
	tags: ReadonlySet<string>;
	blob: Blob;
	headers: Headers;
	request: Request;
	response: Response;
	anything: unknown;
}

/** Pruned: passed as a `Value`. */
export interface Opaque {
	entries: Map<string, string>;
}

/** A capability with a property, an optional parameter, and a member named like a Rust trait method. */
export interface Counter extends RpcTarget {
	readonly value: number;
	increment(by?: number): Promise<number>;
	/** A new counter starting at this one's value. */
	clone(): Promise<Counter>;
}

/** Generic data holding a capability. */
export interface Watch<View> {
	view: View;
	label: string;
}

/** A capability that is a function. */
export type Square = (n: number) => number;

/** Implemented by the caller of `FixtureApi.listen`. */
export interface Listener {
	notify(event: string): void;
}

/** Owned by the caller until disposed. */
export interface Lease extends Disposable {}

/** The main object of `peer.mjs`. */
export interface FixtureApi {
	echoItem(item: Item): Promise<Item>;
	/** Returns `values` after checking that each field arrived as its JS type. */
	echoJsTypes(values: JsTypes): Promise<JsTypes>;
	describe(shape: Shape): Promise<string>;
	area(shape: Shape): Promise<Outcome<number>>;
	pick(source: Source): Promise<Source>;
	apply(ops: Op[]): Promise<Op[]>;
	stdin(input: Uint8Array | "stream"): Promise<string>;
	sizes(): Promise<(Base & { size: number })[]>;
	makeCounter(start: number): Promise<Counter>;
	watchCounter(start: number): Promise<Watch<Counter>>;
	/** Increments `counter` and returns its new value. */
	bump(counter: Counter): Promise<number>;
	bumpLimited(counter: Pick<Counter, "increment">): Promise<number>;
	listen(listener: Listener, events: string[]): Promise<void>;
	callSquare(square: Square, n: number): Promise<number>;
	squarer(): Promise<Square>;
	numbers(n: number): Promise<ReadableStream<number>>;
	lease(): Promise<Lease>;
	leaseReleased(): Promise<boolean>;
	/** Calls `RustService.greet` on the Rust peer's main object. */
	askRust(name: string): Promise<string>;
	/** Whether `RustService.find` returns undefined, rather than null, for `key`. */
	rustFindsUndefined(key: string): Promise<boolean>;
	fail(message: string): Promise<void>;
}

/** The main object the Rust peer serves. */
export interface RustService {
	readonly version: string;
	greet(name: string): Promise<string>;
	find(key: string): Promise<string | undefined>;
}
