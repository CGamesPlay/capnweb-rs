// Generating the Rust bindings a config describes.

import { execFileSync } from "node:child_process";
import { dirname, relative } from "node:path";

import ts from "typescript";

import { ConfigError, loadConfig } from "./config.ts";
import { emit } from "./emit.ts";
import { buildModel, GenError } from "./model.ts";

/** Generates the bindings for the config at `configPath`, returning the Rust source. */
export function generate(configPath: string): { output: string; source: string } {
	const config = loadConfig(configPath);
	const parsed = ts.getParsedCommandLineOfConfigFile(config.tsconfig, {}, {
		...ts.sys,
		onUnRecoverableConfigFileDiagnostic: (d) => {
			throw new ConfigError(ts.flattenDiagnosticMessageText(d.messageText, "\n"));
		},
	});
	if (!parsed) throw new ConfigError(`cannot read ${config.tsconfig}`);
	const program = ts.createProgram({ rootNames: parsed.fileNames, options: { ...parsed.options, noEmit: true } });
	const model = buildModel(program, config);
	const regenerate = relative(dirname(config.output), configPath);
	const rust = emit(model, regenerate);
	const formatted = execFileSync("rustfmt", ["--edition", "2024"], {
		input: rust,
		encoding: "utf8",
	});
	return { output: config.output, source: formatted };
}
