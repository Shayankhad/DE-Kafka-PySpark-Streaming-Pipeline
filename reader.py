from pathlib import Path

IGNORE = {
    ".git", "__pycache__", ".venv", ".idea",
    "structure.txt", "test_kafka.ipynb", 
    "test_spark.ipynb", "reader.py"
}

def generate_tree(path, prefix=""):
    lines = []
    items = [
        p for p in sorted(path.iterdir(), key=lambda x: (x.is_file(), x.name))
        if p.name not in IGNORE
    ]

    for i, item in enumerate(items):
        connector = "└─ " if i == len(items) - 1 else "├─ "
        lines.append(prefix + connector + item.name)

        if item.is_dir():
            extension = "   " if i == len(items) - 1 else "│  "
            lines.extend(generate_tree(item, prefix + extension))

    return lines


def collect_code_files(path, code_extensions=None):
    """Recursively collect paths of files with given extensions."""
    if code_extensions is None:
        # code_extensions = {".py", ".sql"}
        code_extensions = {".sql"}
    
    files = []
    for item in sorted(path.iterdir(), key=lambda x: (x.is_file(), x.name)):
        if item.name in IGNORE:
            continue
        if item.is_file() and item.suffix in code_extensions:
            files.append(item)
        elif item.is_dir():
            files.extend(collect_code_files(item, code_extensions))
    
    return files


def read_file_content(file_path):
    """Read file content with UTF-8 encoding, fallback to latin-1."""
    try:
        with open(file_path, "r", encoding="utf-8") as f:
            return f.read()
    except UnicodeDecodeError:
        with open(file_path, "r", encoding="latin-1") as f:
            return f.read()


script_dir = Path(__file__).resolve().parent   # where the script lives
root = Path.cwd()                               # directory you run it from

# Build output lines
output_lines = [f"{root.name}/"]
output_lines.extend(generate_tree(root))

# Add a separator and then append file contents
output_lines.append("")
output_lines.append("=" * 60)
output_lines.append("FILE CONTENTS")
output_lines.append("=" * 60)

# Collect and append .py and .sql files
code_files = collect_code_files(root)

for file_path in code_files:
    relative_path = file_path.relative_to(root)
    output_lines.append("")
    output_lines.append(f"===== ./{relative_path} =====")
    output_lines.append(read_file_content(file_path))

# Write everything to structure.txt
output_file = script_dir / "structure.txt"

with open(output_file, "w", encoding="utf-8") as f:
    f.write("\n".join(output_lines))

print(f"Scanned: {root}")
print(f"Saved to: {output_file}")
print(f"Code files included: {len(code_files)}")