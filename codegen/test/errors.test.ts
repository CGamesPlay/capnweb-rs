// Each class of declaration the generator refuses, with where it was reached.

import assert from "node:assert/strict";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { after, test } from "node:test";

import { ConfigError } from "../src/config.ts";
import { generate } from "../src/generate.ts";
import { GenError } from "../src/model.ts";

const dirs: string[] = [];
after(() => {
	for (const dir of dirs) rmSync(dir, { recursive: true });
});

/**
 * Generates from `source` with `Api` as the client root, plus any other
 * config, returning the generated Rust.
 */
function generateFrom(source: string, config: Record<string, unknown> = {}): string {
	const dir = mkdtempSync(join(tmpdir(), "capnweb-codegen-"));
	dirs.push(dir);
	writeFileSync(join(dir, "api.ts"), source);
	writeFileSync(
		join(dir, "tsconfig.json"),
		JSON.stringify({ compilerOptions: { strict: true, lib: ["ES2022"], noEmit: true }, files: ["api.ts"] }),
	);
	writeFileSync(
		join(dir, "codegen.json"),
		JSON.stringify({ tsconfig: "tsconfig.json", client: ["Api"], output: "out.rs", ...config }),
	);
	return generate(join(dir, "codegen.json")).source;
}

const refusals: [string, string, RegExp, string[]][] = [
	["an unmappable type names the position to prune", "export interface Api { get(): Promise<{ data: symbol }>; }", /symbol cannot be mapped; prune "Api\.get\.data" to pass it as a Value/, ["Api", "Api.get", "ApiGet.data"]],
	["an object with both an index signature and properties is refused", "export interface Api { get(): Promise<{ [k: string]: number; n: number }>; }", /as it has both an index signature and properties/, ["Api", "Api.get"]],
	["a tuple with optional elements is refused", "export interface Api { get(): Promise<[string, number?]>; }", /as it has optional or rest elements/, ["Api", "Api.get"]],
	["an overloaded method is refused", "export interface Api { f(a: string): Promise<void>; f(a: number): Promise<void>; }", /overloaded method f/, ["Api", "Api.f"]],
	["a rest parameter is refused", "export interface Api { f(...a: string[]): Promise<void>; }", /rest parameter a/, ["Api", "Api.f"]],
	["a generic capability is refused", "export interface Box<T> { get(): Promise<T>; }\nexport interface Api { box(): Promise<Box<string>>; }", /generic capability Box/, ["Api", "Api.box"]],
	["a capability inside a generic type is refused", "export interface W<T> { sub: { on(v: T): void } }\nexport interface Api { w(): Promise<W<string>>; }", /generic capability WSub/, ["Api", "Api.w", "W.sub"]],
	["a callable capability with a method named call is refused", "export interface F { (n: number): number; call(): void }\nexport interface Api { f(): Promise<F>; }", /capability F is callable and has a method named call/, ["Api", "Api.f"]],
	["a root that is not a capability is refused", "export interface Api { x: number }", /root Api is not a capability/, ["Api"]],
	["object arms of a union need a property that tells them apart", 'export type Shape = { a: "x" | "y" } | { a: "y"; b: number };\nexport interface Api { get(): Promise<Shape>; }', /Shape cannot be mapped, as an object arm has every required key of another and no literal property tells them apart; prune "Shape"/, ["Api", "Api.get"]],
];

for (const [name, source, message, path] of refusals) {
	test(name, () => {
		assert.throws(
			() => generateFrom(source),
			(e: unknown) => {
				assert.ok(e instanceof GenError, String(e));
				assert.match(e.message, message);
				assert.deepEqual(e.path, path);
				return true;
			},
		);
	});
}

test("a pruned position becomes a Value", () => {
	generateFrom("export interface Api { get(): Promise<{ data: symbol }>; }", { prune: ["Api.get.data"] });
});

test("JS builtins map to the crate's types, with their element types", () => {
	const rust = generateFrom(
		"export interface Api { get(): Promise<{ a: unknown; b: Map<number, Date>; c: ReadonlySet<bigint>; e: TypeError }>; }",
	);
	assert.match(rust, /pub a: capnweb::Value,/);
	assert.match(rust, /pub b: capnweb::js::Map<f64, capnweb::js::Date>,/);
	assert.match(rust, /pub c: capnweb::js::Set<capnweb::js::BigInt>,/);
	assert.match(rust, /pub e: capnweb::Error,/);
});

test("two types with one Rust name are refused until renamed", () => {
	const source = "export interface Api { a(): Promise<{ x: string }>; aB(): Promise<void>; }\nexport interface ApiA { y: number }\nexport interface Other { f(): Promise<ApiA>; }\nexport interface Both { api(): Promise<Api>; other(): Promise<Other>; }";
	assert.throws(() => generateFrom(source, { client: ["Both"] }), /two types are named ApiA/);
	generateFrom(source, { client: ["Both"], names: { "Api.a": "ApiAResult" } });
});

test("a config with an unknown key is refused", () => {
	assert.throws(() => generateFrom("export interface Api { f(): Promise<void>; }", { extra: 1 }), ConfigError);
});

test("number literals in a union are numbers", () => {
	const rust = generateFrom("export interface Api { level(): Promise<{ level: 1 | 2 | 3 }>; }");
	assert.match(rust, /pub level: f64,/);
});

test("object arms whose keys set them apart need no tag", () => {
	const rust = generateFrom(
		"export type Outcome = { data: string } | { error: string };\n" +
			"export interface Api { get(): Promise<Outcome>; }",
	);
	assert.match(rust, /pub enum Outcome \{/);
});

test("arms of a generic union are merged like any other", () => {
	const rust = generateFrom(
		"export type Level<T> = T | 1 | 2;\nexport interface Api { get(): Promise<Level<string>>; }",
	);
	assert.equal(rust.match(/\(f64\)/g)?.length, 1, rust);
});

test("arms of JS builtin types are named for the type and tried before plain data", () => {
	const rust = generateFrom("export interface Api { get(): Promise<string | bigint | ReadonlySet<string>>; }");
	assert.match(rust, /BigInt\(capnweb::js::BigInt\),\n\s*Set\(capnweb::js::Set<String>\),\n\s*String\(String\),/, rust);
});
