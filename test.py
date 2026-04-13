from datetime import datetime;
from pathlib import Path;
import subprocess;

def run(
    cmd: list[str], 
    **kwargs
):
    """
    Execute a shell command and raise an error if it fails.

    Parameters
    ----------
    cmd : list[str]
        Command and arguments as a list of strings, e.g. ["docker", "ps", "-a"].
    **kwargs :
        Additional keyword arguments passed directly to `subprocess.run()`
        (e.g., cwd, env, stdout, stderr).

    Returns
    -------
    subprocess.CompletedProcess
        The completed process result object.

    Raises
    ------
    subprocess.CalledProcessError
        If the command exits with a non-zero return code.

    Notes
    -----
    Prints the command before running it, prefixed with `$`, to provide
    a shell-like echo of what’s being executed.
    """
    print("$", " ".join(cmd));
    return subprocess.run(cmd, check=True, **kwargs);

now = datetime.now();
year = now.year;
month = now.month - 1;
if month == 0:
    month = 12;
    year -= 1;
YYYY = str(year);
MM = f"{month:02d}";
token_path = Path("tokens/crossref.txt");
token = token_path.read_text(encoding="utf-8").strip();
base_dir = Path(__file__).resolve().parent  # directory of this script;
output_path = base_dir / f"dir/input/downloaded/crossref-{YYYY}-{MM}.tar.gz";
output_path.parent.mkdir(parents=True, exist_ok=True);
url = f"https://api.crossref.org/snapshots/monthly/{YYYY}/{MM}/all.json.tar.gz";

cmd = ["wget", f'--header={token}', "-O", str(output_path), url];
run(cmd);