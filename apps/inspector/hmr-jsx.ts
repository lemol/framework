import type { HmrTransform } from "remix/bun-hmr";

// Make the JSX runtime import visible to bun-hmr. Otherwise Bun injects it
// after the loader rewrites imports, and the renderer sees a different
// Fragment function and drops its children.
const jsx = new Bun.Transpiler({
	loader: "tsx",
	target: "bun",
	autoImportJSX: true,
	tsconfig: {
		compilerOptions: { jsx: "react-jsx", jsxImportSource: "remix/component" },
	},
});

const compileJsx: HmrTransform = (source, { moduleUrl }) => {
	if (!moduleUrl.endsWith(".tsx") || moduleUrl.includes("/node_modules/")) {
		return;
	}

	return { code: jsx.transformSync(source) };
};

export default compileJsx;
