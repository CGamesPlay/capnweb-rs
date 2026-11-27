// capnweb-codegen-rs [--check] <config.json>: writes the Rust bindings the
// config describes, or with --check, fails if the file differs from them.

import { existsSync, readFileSync, writeFileSync } from "node:fs";

import { ConfigError } from "./config.ts";
import { generate } from "./generate.ts";
import { GenError } from "./model.ts";

export function main(args: string[]): number {
	const check = args[0] === "--check";
	const rest = check ? args.slice(1) : args;
	if (rest.length !== 1) {
		process.stderr.write("usage: capnweb-codegen-rs [--check] <config.json>\n");
		return 2;
	}
	try {
		const { output, source } = generate(rest[0]);
		if (!check) {
			writeFileSync(output, source);
			return 0;
		}
		if (existsSync(output) && readFileSync(output, "utf8") === source) return 0;
		process.stderr.write(`error: ${output} is not what ${rest[0]} generates; regenerate it\n`);
		return 1;
	} catch (e) {
		if (e instanceof GenError || e instanceof ConfigError) {
			process.stderr.write(`error: ${e.message}\n`);
			return 1;
		}
		throw e;
	}
}
