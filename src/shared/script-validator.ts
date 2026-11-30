import ts from "typescript";
import type { RunKind } from "./config";

export type Diagnostic = { level: "error" | "warning"; line: number; message: string };

const forbiddenApis = /^(?:Bun\.(?:spawn(?:Sync)?|file|write|serve|listen|connect|dlopen)|process\.(?:dlopen|binding|getBuiltinModule)|(?:globalThis\.)?(?:require|eval|Function))$/;
const forbiddenTargets = /admin\.sock|(?:secrets[\\/]|secrets\.(?:exchange|im|t3)\.json|(?:exchange|im|t3)\.json$)|(?:core|ledger|timeseries)\.db|unix:|https?:\/\/(?:localhost|127\.0\.0\.1|\[::1\])(?:[:/]|$)/i;

export function inspect(source: ts.SourceFile, kind: RunKind): Diagnostic[] {
  const diagnostics: Diagnostic[] = [];
  const bindings = new Map<string, string>();
  let handover = false;
  let stop = false;
  let complete = false;

  const add = (node: ts.Node, message: string, level: Diagnostic["level"] = "error") =>
    diagnostics.push({ level, line: source.getLineAndCharacterOfPosition(node.getStart(source)).line + 1, message });

  function target(node: ts.Node): string {
    if (ts.isIdentifier(node)) return bindings.get(node.text) ?? node.text;
    if (ts.isPropertyAccessExpression(node)) return target(node.expression) + "." + node.name.text;
    if (ts.isElementAccessExpression(node) && ts.isStringLiteralLike(node.argumentExpression)) {
      return target(node.expression) + "." + node.argumentExpression.text;
    }
    return "";
  }

  for (const node of source.statements) {
    if (ts.isImportDeclaration(node)) {
      if (!ts.isStringLiteral(node.moduleSpecifier) || node.moduleSpecifier.text !== "@quant/tools") {
        add(node, "Managed source can only import @quant/tools");
        continue;
      }
      const names = node.importClause?.namedBindings;
      if (names && ts.isNamespaceImport(names)) bindings.set(names.name.text, "@quant/tools");
      if (names && ts.isNamedImports(names)) {
        for (const spec of names.elements) bindings.set(spec.name.text, (spec.propertyName ?? spec.name).text);
      }
    }
    if (ts.isExportDeclaration(node) && node.moduleSpecifier) add(node, "Re-exporting another file is not allowed");
  }

  function visit(node: ts.Node) {
    if (ts.isVariableDeclaration(node) && node.initializer) {
      const origin = target(node.initializer).replace(/^@quant\/tools\./, "");
      if (/^(trade|market|harness|accounts|notify|agents|state)(\.|$)/.test(origin)) {
        if (ts.isIdentifier(node.name)) bindings.set(node.name.text, origin);
        if (ts.isObjectBindingPattern(node.name)) {
          for (const element of node.name.elements) {
            if (ts.isIdentifier(element.name)) {
              bindings.set(element.name.text, origin + "." + (element.propertyName ?? element.name).getText());
            }
          }
        }
      }
    }
    if (ts.isImportEqualsDeclaration(node) || node.kind === ts.SyntaxKind.ImportKeyword || ts.isImportTypeNode(node)) {
      add(node, "Dynamic and indirect imports are not allowed");
    }
    if (ts.isIdentifier(node) || ts.isPropertyAccessExpression(node) || ts.isElementAccessExpression(node)) {
      const name = target(node).replace(/^@quant\/tools\./, "");
      if (kind === "watcher" && /^trade\.(?:openLong|openShort|closeLong|closeShort|cancel|cancelAll|setLeverage)$/.test(name)) {
        add(node, "Watchers use accounts.* for read-only account access");
      }
      if (forbiddenApis.test(name)) add(node, "Managed scripts must use the SDK instead of " + name);
    }
    if (ts.isCallExpression(node)) {
      const name = target(node.expression).replace(/^@quant\/tools\./, "");
      if (name === "harness.onHandover") handover = true;
      if (name === "harness.onStop") stop = true;
      if (name === "harness.complete") complete = true;
      if (name === "Date.now" && kind !== "watcher") add(node, "Use harness.now() with the backtest clock", "warning");
    }
    if (ts.isStringLiteralLike(node) && forbiddenTargets.test(node.text)) {
      add(node, "Direct access to control, secrets or production storage is not allowed");
    }
    ts.forEachChild(node, visit);
  }

  if (source.referencedFiles.length || source.typeReferenceDirectives.length || source.libReferenceDirectives.length) {
    add(source, "External triple-slash references are not allowed");
  }
  visit(source);

  if (kind === "strategy" && !handover) add(source, "Long-term strategies must register harness.onHandover()");
  if (kind === "plan" && !handover && !complete) {
    add(source, "Tactical plans must register harness.onHandover() or call harness.complete()");
  }
  if (kind !== "watcher" && !stop) add(source, "Stop uses the default order-ownership rules", "warning");
  if (kind !== "watcher" && stop && /\b(?:cancelAll|trade\.cancel)\s*\(/.test(source.text)) {
    add(source, "Return order references from onStop. Trading writes are frozen during the callback", "warning");
  }
  return diagnostics;
}

export function validateFile(entry: string, sdk: string, project: string, kind: RunKind) {
  const program = ts.createProgram([entry], {
    noEmit: true,
    strict: true,
    target: ts.ScriptTarget.ESNext,
    module: ts.ModuleKind.ESNext,
    moduleResolution: ts.ModuleResolutionKind.Bundler,
    types: ["bun"],
    typeRoots: [project + "/node_modules/@types"],
    skipLibCheck: true,
    baseUrl: project,
    paths: { "@quant/tools": [sdk] },
  });
  const source = program.getSourceFile(entry);
  if (!source) throw new Error("Cannot read source snapshot");
  const syntax = inspect(source, kind);
  const diagnostics = ts.getPreEmitDiagnostics(program).map<Diagnostic>(diag => ({
    level: "error",
    line: diag.file && diag.start !== undefined ? diag.file.getLineAndCharacterOfPosition(diag.start).line + 1 : 0,
    message: ts.flattenDiagnosticMessageText(diag.messageText, "\n"),
  }));
  return [...new Map([...syntax, ...diagnostics].map(diag => [JSON.stringify(diag), diag])).values()];
}

if (import.meta.main) {
  try {
    const raw = await Bun.stdin.text();
    const { entry, sdk, project, kind } = JSON.parse(raw) as {
      entry: string;
      sdk: string;
      project: string;
      kind: RunKind;
    };
    const diagnostics = validateFile(entry, sdk, project, kind);
    process.stdout.write(JSON.stringify(diagnostics));
  } catch (error) {
    process.stderr.write(error instanceof Error ? error.message : String(error));
    process.exit(1);
  }
}
