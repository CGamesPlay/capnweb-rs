// The generator's configuration file.

import { readFileSync } from "node:fs";
import { dirname, resolve } from "node:path";

export interface Config {
	/** Absolute path of the tsconfig.json that loads the declarations. */
	tsconfig: string;
	client: string[];
	server: string[];
	prune: string[];
	/** Absolute path of the Rust file to write. */
	output: string;
	/** Rust names, by the TS name or the dotted position of the type. */
	names: Record<string, string>;
}

export class ConfigError extends Error {}

/** Reads the config at `path`, resolving its paths against the file's directory. */
export function loadConfig(path: string): Config {
	const raw: unknown = JSON.parse(readFileSync(path, "utf8"));
	if (typeof raw !== "object" || raw === null || Array.isArray(raw)) throw new ConfigError(`${path}: not an object`);
	const fields = raw as Record<string, unknown>;
	const known = new Set(["tsconfig", "client", "server", "prune", "output", "names"]);
	for (const key of Object.keys(fields)) {
		if (!known.has(key)) throw new ConfigError(`${path}: unknown key "${key}"`);
	}
	const base = dirname(resolve(path));
	const string = (key: string): string => {
		const value = fields[key];
		if (typeof value !== "string") throw new ConfigError(`${path}: "${key}" must be a string`);
		return value;
	};
	const strings = (key: string): string[] => {
		const value = fields[key] ?? [];
		if (!Array.isArray(value) || !value.every((v) => typeof v === "string")) {
			throw new ConfigError(`${path}: "${key}" must be an array of strings`);
		}
		return value;
	};
	const names = fields.names ?? {};
	if (typeof names !== "object" || names === null || Object.values(names).some((v) => typeof v !== "string")) {
		throw new ConfigError(`${path}: "names" must map strings to strings`);
	}
	const config: Config = {
		tsconfig: resolve(base, string("tsconfig")),
		client: strings("client"),
		server: strings("server"),
		prune: strings("prune"),
		output: resolve(base, string("output")),
		names: names as Record<string, string>,
	};
	if (config.client.length + config.server.length === 0) {
		throw new ConfigError(`${path}: name at least one root in "client" or "server"`);
	}
	return config;
}
