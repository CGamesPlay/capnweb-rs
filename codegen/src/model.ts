// Builds the model of the Rust to generate from a TypeScript program: the
// declarations reached from the roots, and which sides of each capability
// are needed.

import ts from "typescript";

import type { Config } from "./config.ts";
import { pascal, typeName } from "./names.ts";

export type Side = "client" | "server";

/** A Rust type, as it appears at a use site. */
export type Ty =
	| { k: "string" | "bool" | "f64" | "unit" | "bytes" | "value" | "stub" | "readable" | "writable" }
	| { k: "error" }
	/** A type of `capnweb::js` that takes no type arguments. */
	| { k: "js"; name: JsType }
	| { k: "option" | "vec" | "map" | "set"; of: Ty }
	| { k: "jsmap"; key: Ty; of: Ty }
	| { k: "tuple"; of: Ty[] }
	| { k: "named"; name: string; args: Ty[] }
	| { k: "param"; name: string };

export type JsType = "BigInt" | "RegExp" | "Date" | "Url" | "Headers" | "Blob" | "Request" | "Response";

export interface Field {
	ts: string;
	ty: Ty;
	/** Absent rather than null when there is no value. */
	optional: boolean;
	doc: string;
}

export interface Param {
	ts: string;
	ty: Ty;
	/** Omitted rather than null when there is no value. */
	optional: boolean;
}

export interface Method {
	ts: string;
	params: Param[];
	ret: Ty;
	/** The result is undefined rather than null when there is none. */
	retOptional: boolean;
	doc: string;
}

export interface Property {
	ts: string;
	ty: Ty;
	doc: string;
}

export type Decl =
	| { kind: "struct"; name: string; params: string[]; fields: Field[]; doc: string }
	| { kind: "literals"; name: string; values: string[]; doc: string }
	| {
			kind: "tagged";
			name: string;
			params: string[];
			tag: string;
			/** `true` and `false` for a boolean tag. */
			boolTag: boolean;
			variants: { value: string; fields: Field[] }[];
			doc: string;
	  }
	| { kind: "untagged"; name: string; params: string[]; variants: { name: string; ty: Ty }[]; doc: string }
	| {
			kind: "capability";
			name: string;
			methods: Method[];
			properties: Property[];
			/** The signature of a capability that is itself a function. */
			callable: Method | null;
			sides: Set<Side>;
			doc: string;
	  };

export interface Model {
	decls: Decl[];
}

/** A failure to map the program, with the path from a root to where it happened. */
export class GenError extends Error {
	readonly path: string[];

	constructor(message: string, path: string[]) {
		super(path.length ? `${message}\n  at ${path.join(" -> ")}` : message);
		this.path = path;
	}
}

/** Where a type was reached: names anonymous types, keys `names` overrides, and reports errors. */
interface Pos {
	/** The Rust name an anonymous type here gets, before overrides. */
	name: string;
	/** The `names` key of this position. */
	key: string;
	path: string[];
	/** The type parameters of the generic declaration this position is in. */
	scope: string[];
}

function child(pos: Pos, part: string, hop?: string): Pos {
	return {
		name: pos.name + pascal(part),
		key: `${pos.key}.${part}`,
		path: hop === undefined ? pos.path : [...pos.path, hop],
		scope: pos.scope,
	};
}

function rootPos(name: string, scope: string[] = []): Pos {
	return { name, key: name, path: [name], scope };
}

/** The params of `scope` that `decl` refers to, in order. */
function usedParams(decl: Decl, scope: string[]): string[] {
	const body = JSON.stringify(decl);
	return scope.filter((p) => body.includes(JSON.stringify({ k: "param", name: p })));
}

const flip = (side: Side): Side => (side === "client" ? "server" : "client");

const TRANSPARENT_LIB_ALIASES = new Set(["Pick", "Omit", "Partial", "Required", "Readonly", "Record"]);
/** Library types the crate has a type of `capnweb::js` for, by TS name. */
const JS_TYPES = new Map<string, JsType>([
	["RegExp", "RegExp"],
	["Date", "Date"],
	["URL", "Url"],
	["Headers", "Headers"],
	["Blob", "Blob"],
	["Request", "Request"],
	["Response", "Response"],
]);
const ERROR_TYPES = new Set([
	"Error",
	"AggregateError",
	"EvalError",
	"RangeError",
	"ReferenceError",
	"SyntaxError",
	"TypeError",
	"URIError",
]);
export function buildModel(program: ts.Program, config: Config): Model {
	return new Builder(program, config).build();
}

class Builder {
	private readonly checker: ts.TypeChecker;
	private readonly decls = new Map<string, Decl>();
	/** Rust names of named TS declarations, by symbol. */
	private readonly symbolNames = new Map<ts.Symbol, string>();
	/** Rust names of anonymous types, by type. */
	private readonly anonNames = new Map<ts.Type, string>();
	/** Names of anonymous declarations, by the structure of their body. */
	private readonly shapes = new Map<string, string>();
	/** Declarations whose body has been walked for a side. */
	private readonly walked = new Set<string>();
	private readonly usedNames = new Set<string>();

	private readonly program: ts.Program;
	private readonly config: Config;

	constructor(program: ts.Program, config: Config) {
		this.program = program;
		this.config = config;
		this.checker = program.getTypeChecker();
	}

	build(): Model {
		for (const [side, roots] of [
			["client", this.config.client],
			["server", this.config.server],
		] as const) {
			for (const root of roots) {
				const symbol = this.findRoot(root);
				const type = this.checker.getDeclaredTypeOfSymbol(symbol);
				const ty = this.convert(type, side, rootPos(root));
				const decl = ty.k === "named" ? this.decls.get(ty.name) : undefined;
				if (decl?.kind !== "capability") {
					throw new GenError(`root ${root} is not a capability`, [root]);
				}
			}
		}
		return { decls: [...this.decls.values()] };
	}

	private findRoot(name: string): ts.Symbol {
		const found: ts.Symbol[] = [];
		for (const file of this.program.getRootFileNames()) {
			const source = this.program.getSourceFile(file);
			const module = source && this.checker.getSymbolAtLocation(source);
			if (!module) continue;
			for (const exported of this.checker.getExportsOfModule(module)) {
				if (exported.name !== name) continue;
				const symbol =
					exported.flags & ts.SymbolFlags.Alias ? this.checker.getAliasedSymbol(exported) : exported;
				if (!found.includes(symbol)) found.push(symbol);
			}
		}
		if (found.length === 0) throw new GenError(`root ${name} is not exported by any file of the program`, []);
		if (found.length > 1) throw new GenError(`root ${name} is exported as several different types`, []);
		return found[0];
	}

	// -------------------------------------------------------------------------
	// Use sites

	private convert(type: ts.Type, side: Side, pos: Pos): Ty {
		const symbol = this.namedRef(type)?.symbol ?? type.getSymbol();
		if (this.config.prune.includes(pos.key) || (symbol && this.isPruned(symbol))) {
			return { k: this.isCapability(type) ? "stub" : "value" };
		}
		if (type.aliasSymbol?.name === "JsonValue") return { k: "value" };

		const flags = type.flags;
		if (flags & (ts.TypeFlags.Any | ts.TypeFlags.Unknown)) return { k: "value" };
		if (flags & (ts.TypeFlags.BigInt | ts.TypeFlags.BigIntLiteral)) return { k: "js", name: "BigInt" };
		if (flags & ts.TypeFlags.TypeParameter) return { k: "param", name: type.getSymbol()!.name };
		if (flags & (ts.TypeFlags.String | ts.TypeFlags.TemplateLiteral)) return { k: "string" };
		if (flags & (ts.TypeFlags.Number | ts.TypeFlags.NumberLiteral)) return { k: "f64" };
		if (flags & (ts.TypeFlags.Boolean | ts.TypeFlags.BooleanLiteral)) return { k: "bool" };
		if (flags & (ts.TypeFlags.Void | ts.TypeFlags.Undefined)) return { k: "unit" };
		if (flags & ts.TypeFlags.StringLiteral) {
			const name = this.anonName(type, pos);
			if (!this.decls.has(name)) {
				this.decls.set(name, { kind: "literals", name, values: [(type as ts.StringLiteralType).value], doc: "" });
			}
			return { k: "named", name, args: [] };
		}
		if (flags & ts.TypeFlags.Union) return this.convertUnion(type as ts.UnionType, side, pos);
		if (flags & ts.TypeFlags.Intersection) {
			const parts = (type as ts.IntersectionType).types;
			if (parts.some((t) => t.flags & ts.TypeFlags.String)) return { k: "string" };
			if (parts.some((t) => t.flags & ts.TypeFlags.Number)) return { k: "f64" };
			return this.convertObject(type, side, pos);
		}
		if (flags & ts.TypeFlags.Object) return this.convertObject(type, side, pos);
		throw this.unmappable(type, pos);
	}

	private unmappable(type: ts.Type, pos: Pos, why = ""): GenError {
		return new GenError(`${this.show(type)} cannot be mapped${why}; prune "${pos.key}" to pass it as a Value`, pos.path);
	}

	private convertObject(type: ts.Type, side: Side, pos: Pos): Ty {
		const builtin = this.builtinName(type);
		if (builtin !== undefined) {
			const args = this.typeArgs(type);
			switch (builtin) {
				case "Array":
				case "ReadonlyArray":
					return { k: "vec", of: this.convert(args[0], side, child(pos, "item")) };
				case "Promise":
				case "PromiseLike":
					return this.convert(args[0], side, pos);
				case "Uint8Array":
					return { k: "bytes" };
				case "ReadableStream":
				case "WritableStream":
					// Elements are untyped, but capabilities in them still need their sides.
					if (args[0]) this.convert(args[0], side, child(pos, "item"));
					return { k: builtin === "ReadableStream" ? "readable" : "writable" };
				case "Map":
				case "ReadonlyMap":
					return {
						k: "jsmap",
						key: this.convert(args[0], side, child(pos, "key")),
						of: this.convert(args[1], side, child(pos, "value")),
					};
				case "Set":
				case "ReadonlySet":
					return { k: "set", of: this.convert(args[0], side, child(pos, "item")) };
				case "Disposable":
				case "RpcTarget":
					return { k: "stub" };
			}
			const js = JS_TYPES.get(builtin);
			if (js !== undefined) return { k: "js", name: js };
			if (ERROR_TYPES.has(builtin)) return { k: "error" };
		}
		if (this.checker.isTupleType(type)) return this.convertTuple(type as ts.TupleTypeReference, side, pos);

		const properties = this.members(type);
		// Keys are strings on the wire, whatever the index's key type.
		const index = this.checker.getIndexInfosOfType(type)[0];
		if (index && properties.length === 0) {
			return { k: "map", of: this.convert(index.type, side, child(pos, "value")) };
		}
		if (index) throw this.unmappable(type, pos, ", as it has both an index signature and properties");
		if (properties.length === 0 && !this.isCapability(type)) {
			// Only `[Symbol.dispose]` or capnweb's brand: a capability with no methods, like `Disposable`.
			if (this.checker.getPropertiesOfType(type).length > 0) return { k: "stub" };
			throw this.unmappable(type, pos, ", as it has no properties");
		}

		const named = this.namedRef(type);
		if (named) {
			const name = this.nameOf(named.symbol);
			const params = this.typeParamNames(named.symbol);
			const args = named.args.slice(0, params.length).map((a, i) => this.convert(a, side, child(pos, params[i])));
			this.walk(name, this.checker.getDeclaredTypeOfSymbol(named.symbol), side, { ...rootPos(name, params), path: pos.path }, params);
			return { k: "named", name, args };
		}
		this.walk(this.anonName(type, pos), type, side, pos, []);
		return this.anonUse(type);
	}

	private convertTuple(type: ts.TupleTypeReference, side: Side, pos: Pos): Ty {
		const target = type.target;
		const all = this.checker.getTypeArguments(type);
		if (target.hasRestElement && all.every((e) => e === all[0])) {
			// `[T, ...T[]]`: an array that is not empty.
			return { k: "vec", of: this.convert(all[0], side, child(pos, "item")) };
		}
		if (target.elementFlags.some((f) => !(f & ts.ElementFlags.Required))) {
			throw this.unmappable(type, pos, ", as it has optional or rest elements");
		}
		const elements = this.checker.getTypeArguments(type).slice(0, target.fixedLength);
		return {
			k: "tuple",
			of: elements.map((e, i) => this.convert(e, side, child(pos, i === 0 ? "tag" : String(i)))),
		};
	}

	private convertUnion(type: ts.UnionType, side: Side, pos: Pos): Ty {
		const arms = this.unionArms(type);
		const optional = type.types.some((t) => t.flags & NULLISH);
		if (arms.length === 0) throw this.unmappable(type, pos);

		let inner: Ty;
		if (arms.length === 1) {
			inner = this.convert(arms[0], side, pos);
		} else {
			const name = type.aliasSymbol && !this.isLibSymbol(type.aliasSymbol) ? this.nameOf(type.aliasSymbol) : null;
			if (name !== null) {
				const params = this.typeParamNames(type.aliasSymbol!);
				const args = (type.aliasTypeArguments ?? []).map((a, i) => this.convert(a, side, child(pos, params[i])));
				const declared = this.checker.getDeclaredTypeOfSymbol(type.aliasSymbol!);
				this.walk(name, declared, side, { ...rootPos(name, params), path: pos.path }, params);
				inner = { k: "named", name, args };
			} else {
				this.walkUnion(this.anonName(type, pos), type, arms, side, pos, []);
				inner = this.anonUse(type);
			}
		}
		return optional ? { k: "option", of: inner } : inner;
	}

	// -------------------------------------------------------------------------
	// Declarations

	/** Converts the body of the declaration `name` for `side`, once per side. */
	private walk(name: string, type: ts.Type, side: Side, pos: Pos, params: string[]): void {
		if (type.flags & ts.TypeFlags.Union) {
			this.walkUnion(name, type, this.unionArms(type as ts.UnionType), side, pos, params);
			return;
		}
		const key = `${name}\0${side}`;
		if (this.walked.has(key)) return;
		this.walked.add(key);

		if (this.isCapability(type)) {
			if (params.length || pos.scope.length) {
				throw new GenError(`generic capability ${name} cannot be mapped`, pos.path);
			}
			this.walkCapability(name, type, side, pos);
			return;
		}
		const fields = this.fields(type, side, pos);
		this.define(name, type, pos, { kind: "struct", name, params, fields, doc: this.docOf(type) });
	}

	/**
	 * The arms of `type` that are not nullish, with `true | false` merged into
	 * `boolean` and numbers merged into `number`: Rust has no literal types
	 * for them, and two arms of one Rust type could not be told apart.
	 */
	private unionArms(type: ts.UnionType): ts.Type[] {
		let arms = type.types.filter((t) => !(t.flags & NULLISH));
		const hasTrue = arms.some((t) => t.flags & ts.TypeFlags.BooleanLiteral && this.show(t) === "true");
		const hasFalse = arms.some((t) => t.flags & ts.TypeFlags.BooleanLiteral && this.show(t) === "false");
		if (hasTrue && hasFalse) {
			arms = arms.filter((t) => !(t.flags & ts.TypeFlags.BooleanLiteral));
			arms.push(this.checker.getBooleanType());
		}
		const numeric = ts.TypeFlags.Number | ts.TypeFlags.NumberLiteral;
		if (arms.filter((t) => t.flags & numeric).length > 1) {
			arms = arms.filter((t) => !(t.flags & numeric));
			arms.push(this.checker.getNumberType());
		}
		return arms;
	}

	private walkUnion(name: string, type: ts.Type, arms: ts.Type[], side: Side, pos: Pos, params: string[]): void {
		const key = `${name}\0${side}`;
		if (this.walked.has(key)) return;
		this.walked.add(key);
		const doc = this.docOf(type);

		if (arms.every((t) => t.flags & ts.TypeFlags.StringLiteral)) {
			const values = arms.map((t) => (t as ts.StringLiteralType).value);
			this.define(name, type, pos, { kind: "literals", name, values, doc });
			return;
		}

		const isObject = (t: ts.Type) =>
			t.flags & (ts.TypeFlags.Object | ts.TypeFlags.Intersection) && !this.isCapability(t);
		const tag = arms.every(isObject) ? this.discriminant(arms) : null;
		if (tag !== null) {
			// An arm whose tag may hold several literals becomes a variant per
			// literal, so that each survives a round trip.
			const variants = arms.flatMap((arm) => {
				const values = this.literalValues(this.checker.getTypeOfSymbol(this.checker.getPropertyOfType(arm, tag)!))!;
				const fields = this.fields(arm, side, child(pos, values[0]), tag);
				return values.map((value) => ({ value, fields }));
			});
			const boolTag = variants.every((v) => v.value === "true" || v.value === "false");
			this.define(name, type, pos, { kind: "tagged", name, params, tag, boolTag, variants, doc });
			return;
		}

		// Serde decodes an object as the first arm whose required keys it has.
		const objects = arms.filter(
			(t) => isObject(t) && this.builtinName(t) === undefined && !this.checker.isTupleType(t) && !isBranded(t),
		);
		const overlapping = objects.some((a) =>
			objects.some((b) => a !== b && this.requiredKeys(a).every((k) => this.mayHaveKey(b, k))),
		);
		if (overlapping) {
			throw this.unmappable(
				type,
				pos,
				", as an object arm has every required key of another and no literal property tells them apart",
			);
		}
		const variants = arms.map((arm, i) => {
			const armName = this.armName(arm, i);
			const ty = this.convert(arm, side, child(pos, armName));
			return { name: armName, ty };
		});
		this.define(name, type, pos, { kind: "untagged", name, params, variants, doc });
	}

	private walkCapability(name: string, type: ts.Type, side: Side, pos: Pos): void {
		const existing = this.decls.get(name);
		const decl =
			existing?.kind === "capability"
				? existing
				: ({
						kind: "capability",
						name,
						methods: [],
						properties: [],
						callable: null,
						sides: new Set(),
						doc: this.docOf(type),
					} satisfies Decl);
		decl.sides.add(side);

		const methods: Method[] = [];
		const properties: Property[] = [];
		for (const member of this.members(type)) {
			const memberType = this.checker.getTypeOfSymbol(member);
			const memberPos = child({ ...pos, name }, member.name, `${name}.${member.name}`);
			const signatures = memberType.getCallSignatures();
			if (signatures.length > 0) {
				methods.push(this.method(member.name, signatures, side, memberPos, this.symbolDoc(member)));
			} else {
				properties.push({ ts: member.name, ty: this.convert(memberType, side, memberPos), doc: this.symbolDoc(member) });
			}
		}
		const callSignatures = type.getCallSignatures();
		const callable = callSignatures.length > 0 ? this.method("call", callSignatures, side, pos, "") : null;
		if (callable && methods.some((m) => m.ts === "call")) {
			throw new GenError(`capability ${name} is callable and has a method named call`, pos.path);
		}
		decl.methods = methods;
		decl.properties = properties;
		decl.callable = callable;
		if (!existing) this.define(name, type, pos, decl);
	}

	private method(tsName: string, signatures: readonly ts.Signature[], side: Side, pos: Pos, doc: string): Method {
		if (signatures.length > 1) throw new GenError(`overloaded method ${tsName} cannot be mapped`, pos.path);
		const signature = signatures[0];
		const params = signature.getParameters().map((p) => {
			const decl = p.valueDeclaration as ts.ParameterDeclaration | undefined;
			if (decl?.dotDotDotToken) throw new GenError(`rest parameter ${p.name} cannot be mapped`, pos.path);
			const paramPos = child(pos, p.name, `(${p.name})`);
			const paramType = this.checker.getTypeOfSymbol(p);
			let ty = this.convert(paramType, flip(side), paramPos);
			const optional = (decl !== undefined && (decl.questionToken || decl.initializer) !== undefined) || undefinedNotNull(paramType);
			if (optional && ty.k !== "option") ty = { k: "option", of: ty };
			return { ts: p.name, ty, optional };
		});
		if (params.length > 8) throw new GenError(`method ${tsName} has more than 8 parameters`, pos.path);
		const returnType = signature.getReturnType();
		const ret = this.convert(returnType, side, pos);
		const awaited = this.checker.getAwaitedType(returnType) ?? returnType;
		return { ts: tsName, params, ret, retOptional: undefinedNotNull(awaited), doc };
	}

	private fields(type: ts.Type, side: Side, pos: Pos, skip?: string): Field[] {
		return this.members(type).filter((m) => m.name !== skip).map((member) => {
			const memberPos = child(pos, member.name, `${pos.name}.${member.name}`);
			const memberType = this.checker.getTypeOfSymbol(member);
			const optional = (member.flags & ts.SymbolFlags.Optional) !== 0 || undefinedNotNull(memberType);
			let ty = this.convert(memberType, side, memberPos);
			if (optional && ty.k !== "option") ty = { k: "option", of: ty };
			return { ts: member.name, ty, optional, doc: this.symbolDoc(member) };
		});
	}

	/** Records `decl` as `name`, reusing the name of an anonymous declaration of the same shape. */
	private define(name: string, type: ts.Type, pos: Pos, decl: Decl): void {
		const anonymous = this.anonNames.get(type) === name;
		if (anonymous && "params" in decl) decl.params = usedParams(decl, pos.scope);
		if (anonymous && decl.kind !== "capability") {
			const shape = JSON.stringify({ ...decl, name: "", doc: "" });
			const existing = this.shapes.get(shape);
			if (existing !== undefined && existing !== name) {
				this.anonNames.set(type, existing);
				this.usedNames.delete(name);
				return;
			}
			this.shapes.set(shape, name);
		}
		decl.name = name;
		this.decls.set(name, decl);
	}

	// -------------------------------------------------------------------------
	// Naming

	private nameOf(symbol: ts.Symbol): string {
		const known = this.symbolNames.get(symbol);
		if (known !== undefined) return known;
		const name = this.config.names[symbol.name] ?? typeName(symbol.name);
		if (this.usedNames.has(name)) {
			throw new GenError(`two types are named ${name}; rename one with "names"`, []);
		}
		this.usedNames.add(name);
		this.symbolNames.set(symbol, name);
		return name;
	}

	private anonName(type: ts.Type, pos: Pos): string {
		const known = this.anonNames.get(type);
		if (known !== undefined) return known;
		const name = this.config.names[pos.key] ?? pos.name;
		if (this.usedNames.has(name)) {
			throw new GenError(`two types are named ${name}; rename one with "names" (key "${pos.key}")`, pos.path);
		}
		this.usedNames.add(name);
		this.anonNames.set(type, name);
		return name;
	}

	/** The use of the anonymous declaration of `type`, passing on the params it takes. */
	private anonUse(type: ts.Type): Ty {
		const name = this.anonNames.get(type)!;
		const decl = this.decls.get(name);
		const params = decl && "params" in decl ? decl.params : [];
		return { k: "named", name, args: params.map((p) => ({ k: "param", name: p })) };
	}

	private armName(arm: ts.Type, index: number): string {
		if (arm.flags & ts.TypeFlags.StringLiteral) return (arm as ts.StringLiteralType).value;
		if (arm.flags & ts.TypeFlags.String) return "String";
		if (arm.flags & ts.TypeFlags.Number) return "Number";
		if (arm.flags & ts.TypeFlags.Boolean) return "Bool";
		if (this.checker.isTupleType(arm)) {
			const first = this.checker.getTypeArguments(arm as ts.TypeReference)[0];
			if (first && first.flags & ts.TypeFlags.StringLiteral) return (first as ts.StringLiteralType).value;
		}
		const builtin = this.builtinName(arm);
		if (builtin === "Uint8Array") return "Bytes";
		if (arm.flags & (ts.TypeFlags.BigInt | ts.TypeFlags.BigIntLiteral)) return "BigInt";
		if (builtin !== undefined) {
			if (/^(Readonly)?(Array|Map|Set)$/.test(builtin)) return builtin.replace(/^Readonly/, "");
			const name = JS_TYPES.get(builtin) ?? (ERROR_TYPES.has(builtin) ? "Error" : undefined);
			if (name !== undefined) return name;
		}
		const named = this.namedRef(arm);
		if (named) return named.symbol.name;
		return `Variant${index}`;
	}

	// -------------------------------------------------------------------------
	// Type inspection

	/** The named declaration `type` refers to, with its type arguments. */
	private namedRef(type: ts.Type): { symbol: ts.Symbol; args: readonly ts.Type[] } | null {
		const alias = type.aliasSymbol;
		if (alias && !this.isLibSymbol(alias)) return { symbol: alias, args: type.aliasTypeArguments ?? [] };
		if (alias && TRANSPARENT_LIB_ALIASES.has(alias.name)) return null;
		const symbol = type.getSymbol();
		if (!symbol || !(symbol.flags & (ts.SymbolFlags.Interface | ts.SymbolFlags.Class))) return null;
		if (this.isLibSymbol(symbol)) return null;
		const args =
			(objectFlags(type) & ts.ObjectFlags.Reference) !== 0
				? this.checker.getTypeArguments(type as ts.TypeReference)
				: [];
		return { symbol, args };
	}

	private typeParamNames(symbol: ts.Symbol): string[] {
		for (const decl of symbol.declarations ?? []) {
			if (ts.isInterfaceDeclaration(decl) || ts.isTypeAliasDeclaration(decl) || ts.isClassDeclaration(decl)) {
				if (decl.typeParameters) return decl.typeParameters.map((p) => p.name.text);
			}
		}
		return [];
	}

	private typeArgs(type: ts.Type): readonly ts.Type[] {
		if (objectFlags(type) & ts.ObjectFlags.Reference) return this.checker.getTypeArguments(type as ts.TypeReference);
		return type.aliasTypeArguments ?? [];
	}

	/** The name of a type the generator maps specially, for types declared by a library. */
	private builtinName(type: ts.Type): string | undefined {
		const symbol = type.getSymbol() ?? type.aliasSymbol;
		if (!symbol) return undefined;
		if (this.isLibSymbol(symbol) || this.isCapnwebSymbol(symbol)) return symbol.name;
		return undefined;
	}

	private isLibSymbol(symbol: ts.Symbol): boolean {
		const decls = symbol.declarations ?? [];
		return (
			decls.length > 0 &&
			decls.every((d) => {
				const file = d.getSourceFile();
				return this.program.isSourceFileDefaultLibrary(file) || /[/\\]node_modules[/\\](typescript|@types[/\\]node|undici-types)[/\\]/.test(file.fileName);
			})
		);
	}

	private isCapnwebSymbol(symbol: ts.Symbol): boolean {
		return (symbol.declarations ?? []).some((d) => /[/\\]node_modules[/\\]capnweb[/\\]/.test(d.getSourceFile().fileName));
	}

	private isPruned(symbol: ts.Symbol): boolean {
		if (this.config.prune.includes(symbol.name)) return true;
		const modules = this.config.prune.filter((p) => p.includes("/") || p.startsWith("@"));
		return (symbol.declarations ?? []).some((d) =>
			modules.some((m) => d.getSourceFile().fileName.includes(`/node_modules/${m}/`)),
		);
	}

	/** The members that cross the wire: not symbol-keyed, and not capnweb's brand. */
	private members(type: ts.Type): ts.Symbol[] {
		return this.checker.getPropertiesOfType(type).filter((p) => {
			if (p.name.startsWith("__@") || p.name.startsWith("__RPC_")) return false;
			return !this.isCapnwebSymbol(p);
		});
	}

	private requiredKeys(type: ts.Type): string[] {
		return this.members(type)
			.filter((p) => !(p.flags & ts.SymbolFlags.Optional))
			.map((p) => p.name);
	}

	/** Whether a value of `type`, an object type, may have the key `key`. */
	private mayHaveKey(type: ts.Type, key: string): boolean {
		if (this.checker.getIndexInfosOfType(type).length > 0) return true;
		return this.members(type).some((p) => p.name === key);
	}

	private isCapability(type: ts.Type): boolean {
		if (type.getCallSignatures().length > 0) return true;
		return this.members(type).some((m) => this.checker.getTypeOfSymbol(m).getCallSignatures().length > 0);
	}

	/** A property every arm has, holding literals that no other arm's holds. */
	private discriminant(arms: ts.Type[]): string | null {
		for (const property of this.members(arms[0])) {
			const values = arms.map((arm) => {
				const p = this.checker.getPropertyOfType(arm, property.name);
				return p ? this.literalValues(this.checker.getTypeOfSymbol(p)) : null;
			});
			if (values.some((v) => v === null)) continue;
			const all = values.flatMap((v) => v!);
			if (new Set(all).size === all.length) return property.name;
		}
		return null;
	}

	/** The literals `type` may be, or `null` when it is not made of literals. */
	private literalValues(type: ts.Type): string[] | null {
		const parts = type.isUnion() ? type.types : [type];
		const values: string[] = [];
		for (const part of parts) {
			if (part.flags & ts.TypeFlags.StringLiteral) values.push((part as ts.StringLiteralType).value);
			else if (part.flags & ts.TypeFlags.BooleanLiteral) values.push(this.show(part));
			else return null;
		}
		return values;
	}

	private show(type: ts.Type): string {
		return this.checker.typeToString(type);
	}

	private docOf(type: ts.Type): string {
		const symbol = type.aliasSymbol ?? type.getSymbol();
		return symbol ? this.symbolDoc(symbol) : "";
	}

	private symbolDoc(symbol: ts.Symbol): string {
		return ts.displayPartsToString(symbol.getDocumentationComment(this.checker));
	}
}

/** Whether `type` is a primitive intersected with a brand, which maps to the primitive. */
function isBranded(type: ts.Type): boolean {
	const primitive = ts.TypeFlags.String | ts.TypeFlags.Number;
	return !!(type.flags & ts.TypeFlags.Intersection) && (type as ts.IntersectionType).types.some((p) => p.flags & primitive);
}

const NULLISH = ts.TypeFlags.Null | ts.TypeFlags.Undefined | ts.TypeFlags.Void;

function objectFlags(type: ts.Type): ts.ObjectFlags {
	return type.flags & ts.TypeFlags.Object ? (type as ts.ObjectType).objectFlags : 0;
}

/** Whether `type` can be undefined but not null. */
function undefinedNotNull(type: ts.Type): boolean {
	const parts = type.flags & ts.TypeFlags.Union ? (type as ts.UnionType).types : [type];
	return parts.some((t) => t.flags & ts.TypeFlags.Undefined) && !parts.some((t) => t.flags & ts.TypeFlags.Null);
}
