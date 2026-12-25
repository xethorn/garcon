"""Docstring completeness guard: every public function documents its
parameters (Args) and its return value (Return/Yield). This prevents
pydoc context from being dropped during refactors."""
import ast
import pathlib

GARCON = pathlib.Path(__file__).parent.parent / "garcon"


def _public_functions(path):
    tree = ast.parse(path.read_text())
    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            if node.name.startswith("_") or node.name == "__init__":
                continue
            yield node


def test_all_public_functions_have_docstrings():
    missing = []
    for path in sorted(GARCON.glob("*.py")):
        for node in _public_functions(path):
            if not ast.get_docstring(node):
                missing.append(f"{path.name}:{node.name}")
    assert not missing, f"Missing docstrings: {missing}"


def test_all_public_functions_document_every_parameter():
    undocumented = []
    for path in sorted(GARCON.glob("*.py")):
        for node in _public_functions(path):
            doc = ast.get_docstring(node) or ""
            params = [a.arg for a in node.args.args if a.arg not in ("self", "cls")]
            params += [a.arg for a in node.args.kwonlyargs]
            for p in params:
                if p not in doc:
                    undocumented.append(f"{path.name}:{node.name} param {p!r}")
    assert not undocumented, f"Undocumented parameters: {undocumented}"


def test_all_public_functions_document_return_value():
    missing = []
    for path in sorted(GARCON.glob("*.py")):
        for node in _public_functions(path):
            if node.returns is None or ast.unparse(node.returns) == "None":
                continue
            doc = ast.get_docstring(node) or ""
            if "Return:" not in doc and "Yield:" not in doc:
                missing.append(f"{path.name}:{node.name} -> {ast.unparse(node.returns)}")
    assert not missing, f"Missing Return/Yield sections: {missing}"
