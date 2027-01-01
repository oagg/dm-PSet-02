"""Execute the analysis against the configured database and save its outputs."""
import argparse
from pathlib import Path

import nbformat
from nbclient import NotebookClient


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', default='reports/data_analysis.executed.ipynb')
    parser.add_argument('--synthetic', action='store_true')
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    notebook = nbformat.read(root / 'data_analysis.ipynb', as_version=4)
    if args.synthetic:
        notebook.cells.insert(0, nbformat.v4.new_markdown_cell(
            '# SYNTHETIC TEST DATA\nThis execution validates queries and charts only. '
            'It does not describe actual NYC taxi demand or revenue.'))
    NotebookClient(notebook, timeout=600, kernel_name='pipeline',
                   resources={'metadata': {'path': str(root)}}).execute()
    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    nbformat.write(notebook, output)
    print(f'Executed all analysis cells: {output}')


if __name__ == '__main__':
    main()
