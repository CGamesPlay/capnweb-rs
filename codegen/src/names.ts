// Rust spellings of TypeScript names.

const WORD = /[A-Z]+(?![a-z])|[A-Z]?[a-z]+|[0-9]+/g;

function words(name: string): string[] {
	return name.match(WORD) ?? [];
}

/** The Rust name of a named TS type: itself when it is already `UpperCamelCase`. */
export function typeName(name: string): string {
	return /^[A-Z][A-Za-z0-9]*$/.test(name) ? name : pascal(name);
}

/** `UpperCamelCase`, word by word. */
export function pascal(name: string): string {
	return words(name)
		.map((w) => w[0].toUpperCase() + w.slice(1).toLowerCase())
		.join("");
}

export function snake(name: string): string {
	return words(name)
		.map((w) => w.toLowerCase())
		.join("_");
}

/** What serde's `rename_all = "camelCase"` makes of a `snake_case` name. */
export function serdeCamel(snakeName: string): string {
	return snakeName
		.split("_")
		.map((w, i) => (i === 0 ? w : w.charAt(0).toUpperCase() + w.slice(1)))
		.join("");
}

const KEYWORDS = new Set([
	"as", "async", "await", "break", "const", "continue", "dyn", "else", "enum", "extern", "false", "fn", "for",
	"gen", "if", "impl", "in", "let", "loop", "match", "mod", "move", "mut", "pub", "ref", "return", "static",
	"struct", "trait", "true", "type", "unsafe", "use", "where", "while", "abstract", "become", "box", "do",
	"final", "macro", "override", "priv", "try", "typeof", "unsized", "virtual", "yield",
]);
const UNRAWABLE = new Set(["self", "Self", "super", "crate", "_"]);

/**
 * A Rust identifier for `name`. Names in `taken` (methods the type already
 * has through a trait) and names that cannot be raw identifiers get a
 * trailing underscore.
 */
export function ident(name: string, taken: ReadonlySet<string> = new Set()): string {
	if (taken.has(name) || UNRAWABLE.has(name)) return `${name}_`;
	if (KEYWORDS.has(name)) return `r#${name}`;
	return name;
}
