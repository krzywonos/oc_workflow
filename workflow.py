# IMPORTS
import argparse;
import ctypes;
import email as emaillib;
import gzip;
import json;
import imaplib;
import luigi;
import math;
import os;
import pandas as pd;
import platform;
import re;
import shutil;
import socket;
import subprocess;
import tarfile;
import time;
import yaml;
from configparser import ConfigParser;
from datetime import datetime;
from multiprocessing import freeze_support;
from oc_validator.main import Validator;
from pathlib import Path;
from ruamel.yaml import YAML;
from ruamel.yaml.comments import CommentedMap;
from selenium import webdriver;
from selenium.webdriver.common.by import By;
from selenium.webdriver.chrome.options import Options;
from selenium.webdriver.support.ui import WebDriverWait;
from selenium.webdriver.support import expected_conditions as EC;
from typing import Callable;
from urllib.parse import urlparse;
 
# CONFIG.YAML VARIABLES
input_dir = "dir/input";
temp_dir = "dir/temp";
output_dir = "dir/output";
preprocess_dir = None;
oc_virtuoso_utilities_dir = None;
oc_meta_dir = None;
oc_meta_dir_error = None;
oc_meta_val_dir = None;
oc_meta_csv_dir = None;
meta2redis_dir = None;
oc_index_config_dir = None;
oc_index_cnc_dir = None;
oc_index_cits2redis_dir = None;
oc_index_dumpindex_dir = None;
oc_index_config_dir = None;
fuseki_image = None;
redis_image = None;
blazegraph_image = None;
redis_container = None;
fuseki_container = None;
blazegraph_container = None;
preprocess_storage_type = None;
preprocess_redis_port = None;
preprocess_redis_db_number = None;
preprocess_sparql_endpoint = None;
validation_type = None;
validation_elimination = None;
meta_config_path = None;
meta_triplestore_url = None;
meta_provenance_triplestore_url = None;
meta_base_iri = None;
meta_context_path = None;
meta_resp_agent = None;
meta_source = None;
meta_cache_endpoint = None;
meta_cache_update_endpoint = None;
meta_graphdb_connector_name = None;
meta_output_dir = None;
meta_redis_container = None;
meta_redis_host = None;
meta_redis_port = None;
meta_redis_db = None;
meta_redis_cache_db = None;
meta_supplier_prefix = None;
meta_rdf_output_in_chunks = None;
meta_workers_number = None;
meta_dir_split_number = None;
meta_items_per_file = None;
meta_default_dir = None;
meta_generate_rdf_files = None;
meta_zip_output_rdf = None;
meta_output_rdf_dir = None;
meta_silencer = None;
meta_normalize_titles = None;
meta_use_doi_api_services = None;
prov_virtuoso_bulk_load = None;
prov_virtuoso_bulk_load_dir = None;
prov_virtuoso_dump = None;
prov_virtuoso_dump_dir = None;
prov_virtuoso_dump_file_limit = None;
prov_virtuoso_dump_compression = None;
prov_virtuoso_custom = None;
prov_virtuoso_name = None;
prov_virtuoso_http_port = None;
prov_virtuoso_isql_port = None;
prov_virtuoso_data_dir = None;
prov_virtuoso_dba_username = None;
prov_virtuoso_dba_password = None;
prov_virtuoso_mount_volume = None;
prov_virtuoso_network = None;
prov_virtuoso_memory = None;
prov_virtuoso_detach = None;
prov_virtuoso_wait_ready = None;
prov_virtuoso_enable_write_permissions = None;
prov_virtuoso_force_remove = None;
index_service = None;
index_cnc_processes = None;
index_date = None;
index_dumpindex_workers = None;
oc_ds_converter_dir = None;
index_download_uri = None;
crossref_download_uri = None;
datacite_generate_email_uri = None;
jalc_download_uri = None;
pubmed_download_uri = None;
openaire_download_uri_1 = None;
openaire_download_uri_2 = None;

# HELPERS
def wait_for_port(
    host: str, 
    port: int, 
    timeout: int = 60
):
    """
    Wait for a TCP port to become available.

    Parameters
    ----------
    host : str
        Hostname or IP address to connect to (e.g., "127.0.0.1").
    port : int
        TCP port number to test (e.g., 8080).
    timeout : int, optional
        Maximum number of seconds to wait before giving up (default: 60).

    Raises
    ------
    TimeoutError
        If the port is not reachable within the given timeout.

    Notes
    -----
    This function repeatedly attempts to open a socket connection to (host, port)
    every 0.5 seconds until successful or until the timeout expires.
    Useful for waiting until a service inside Docker (e.g. Fuseki, Redis)
    is ready to accept connections.
    """
    timeout = 60;
    deadline = time.time() + timeout;
    last_error = None;
    while time.time() < deadline:
        try:
            with socket.create_connection((host, port), timeout=2):
                return;
        except OSError as e:
            last_error = e;
            time.sleep(0.5);
    raise TimeoutError(f"Port {host}:{port} not ready after {timeout}s; last error: {last_error}");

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

def docker_rm(
    container: str
):
    """
    Force-remove a Docker container if it exists.

    Parameters
    ----------
    container : str
        Name or ID of the Docker container to remove.

    Notes
    -----
    Runs `docker rm -f <container>` and ignores errors if the container
    does not exist or is already stopped/removed.
    """
    try:
        run(["docker", "rm", "-f", container], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL);
    except subprocess.CalledProcessError:
        pass;

def get_nested_yaml(
    cfg, 
    dotted, 
    default=None
):
    """
    Retrieve a value from a nested YAML dictionary using a dotted key path.

    Parameters
    ----------
    cfg : dict
        Parsed YAML configuration (as a Python dictionary).
    dotted : str
        Dotted key path, e.g. "redis.host" or "cnc.db_ra".
    default : any, optional
        Default value to return if the path does not exist.

    Returns
    -------
    any
        The retrieved value if found, or `default` if any key along the path is missing.

    Example
    -------
    >>> cfg = {"redis": {"host": "127.0.0.1", "port": 6379}}
    >>> get_nested_yaml(cfg, "redis.host")
    '127.0.0.1'
    >>> get_nested_yaml(cfg, "redis.db", default=0)
    0
    """
    cur = cfg
    for part in dotted.split("."):
        if not isinstance(cur, dict) or part not in cur:
            return default
        cur = cur[part]
    return cur

def expect_in(
    cfg: dict,
    name: str,
    errors: list,
    allowed: set | None = None,
    cast: type | None = None,
    transform: Callable | None = None,
    default=None,
):
    """
    Validate and normalise a configuration entry.

    Parameters
    ----------
    cfg : dict
        Configuration dictionary (will be updated in-place if value passes checks).
    name : str
        Key to fetch from cfg.
    errors : list
        Mutable list to append error messages to.
    allowed : set, optional
        If provided, the value must be one of these.
    cast : callable, optional
        Type constructor or function to cast the value (e.g., int, float, Path).
    transform : callable, optional
        Function applied after casting (e.g., str.lower).
    default : any, optional
        Default to insert if the key is missing.

    Returns
    -------
    The validated/transformed value (or None if invalid/missing).
    """
    val = cfg.get(name, None);

    if val is None:
        if default is not None:
            cfg[name] = default;
            return default;
        errors.append(f"{name}: missing");
        return None;

    if cast is not None:
        try:
            val = cast(val);
        except Exception as e:
            errors.append(f"{name}: invalid type/value {val!r} (expected {cast.__name__}) - {e}");
            return None;

    if transform is not None:
        try:
            val = transform(val);
        except Exception as e:
            errors.append(f"{name}: transform failed ({e})");
            return None;

    if allowed is not None and val not in allowed:
        errors.append(f"{name}: {val!r} not in {sorted(allowed)}");

    cfg[name] = val;
    return val;

def notify(title: str, message: str, success: bool = True):
    """
    Creates a system notification pop-up with the result of the workflow.
    
    Parameters
    ----------
    title: str
        Title of the pop-up.
    message: str
        Message of the pop-up.
    success: bool, optional
        Boolean indicating whether the workflow has completed successfully.
    """
    system = platform.system();

    if system == "Windows":
        icon = 0x40 if success else 0x10  # Info / Error
        ctypes.windll.user32.MessageBoxW(0, message, title, icon);

    elif system == "Darwin":  # macOS
        script = f'display notification "{message}" with title "{title}"';
        subprocess.run(["osascript", "-e", script]);

    elif system == "Linux":
        icon = "dialog-information" if success else "dialog-error";
        subprocess.run(["notify-send", title, message, "-i", icon]);

    else:
        print(f"{title}: {message}");

def clean_directory_except(
        base_dir: str | Path, 
        keep: list[str]
):
    """
    Delete everything inside `base_dir` except for specified subfolders or files.

    Parameters
    ----------
    base_dir : str | Path
        The directory whose contents will be cleaned.
    keep : list[str]
        Names (not full paths) of files or subdirectories to keep.

    Example
    -------
    >>> clean_directory_except("dir/temp", keep=["index-preprocessed", "meta-preprocessed"])
    """
    base = Path(base_dir);
    if not base.is_dir():
        raise NotADirectoryError(base);

    for entry in base.iterdir():
        if entry.name in keep:
            continue;  # skip anything we want to preserve
        if entry.is_dir():
            shutil.rmtree(entry, ignore_errors=True);
        else:
            try:
                entry.unlink();
            except FileNotFoundError:
                pass;

def split_large_csvs(directory: Path, max_rows: int = 100_000, size_threshold_mb: int = 40):
    for csv_file in sorted(directory.glob("*.csv")):
        size_mb = csv_file.stat().st_size / (1024 * 1024);
        if size_mb < size_threshold_mb:
            continue;
        
        print(f"Splitting {csv_file.name} ({size_mb:.0f}MB)...");
        df = pd.read_csv(csv_file, dtype=str, on_bad_lines='skip');
        total_rows = len(df);
        num_chunks = math.ceil(total_rows / max_rows);
        
        for i, start in enumerate(range(0, total_rows, max_rows)):
            chunk = df.iloc[start:start + max_rows];
            out_path = csv_file.parent / f"{csv_file.stem}_part{i}.csv";
            chunk.to_csv(out_path, index=False);
        
        print(f"  Split into {num_chunks} parts, deleting original...");
        csv_file.unlink();

def load_config():
    """
    Validation of the main configuration file and loading its values.
    """
    # path to YAML
    CONFIG_PATH = Path("config.yaml");
    # load
    cfg = yaml.safe_load(CONFIG_PATH.read_text(encoding="utf-8")) or {};
    errors = [];

    validation_type = expect_in(cfg, "validation_type", errors, allowed = {0, 1, 2}, cast = int);
    validation_elimination = expect_in(cfg, "validation_elimination", errors, allowed = {"file", "line", "workflow"}, transform=lambda s: str(s).lower());
    
    meta_rdf_output_in_chunks = expect_in(cfg, "meta_rdf_output_in_chunks", errors, allowed = {0, 1}, cast = int);
    meta_workers_number = expect_in(cfg, "meta_workers_number", errors, cast = int);
    meta_dir_split_number = expect_in(cfg, "meta_dir_split_number", errors, cast = int);
    meta_items_per_file = expect_in(cfg, "meta_items_per_file", errors, cast = int);
    meta_generate_rdf_files = expect_in(cfg, "meta_generate_rdf_files", errors, allowed = {0, 1}, cast = int);
    meta_zip_output_rdf = expect_in(cfg, "meta_zip_output_rdf", errors, allowed = {0, 1}, cast = int);
    meta_normalize_titles = expect_in(cfg, "meta_normalize_titles", errors, allowed = {0, 1}, cast = int);
    meta_use_doi_api_services = expect_in(cfg, "meta_use_doi_api_services", errors, allowed = {0, 1}, cast = int);

    prov_virtuoso_bulk_load = expect_in(cfg, "prov_virtuoso_bulk_load", errors, allowed = {0, 1}, cast = int);
    prov_virtuoso_dump = expect_in(cfg, "prov_virtuoso_dump", errors, allowed = {0, 1}, cast = int);
    prov_virtuoso_dump_file_limit = expect_in(cfg, "prov_virtuoso_dump_file_limit", errors, cast = str);
    prov_virtuoso_dump_compression = expect_in(cfg, "prov_virtuoso_dump_compression", errors, allowed = {0, 1}, cast = int);
    prov_virtuoso_custom = expect_in(cfg, "prov_virtuoso_custom", errors, allowed = {0, 1}, cast = int);
    prov_virtuoso_detach = expect_in(cfg, "prov_virtuoso_detach", errors, allowed = {0, 1}, cast = int);
    prov_virtuoso_wait_ready = expect_in(cfg, "prov_virtuoso_wait_ready", errors, allowed = {0, 1}, cast = int);
    prov_virtuoso_enable_write_permissions = expect_in(cfg, "prov_virtuoso_enable_write_permissions", errors, allowed = {0, 1}, cast = int);
    prov_virtuoso_force_remove = expect_in(cfg, "prov_virtuoso_force_remove", errors, allowed = {0, 1}, cast = int);

    if errors:
        raise ValueError("\n".join(errors));

    for _k, _v in cfg.items():
        globals()[_k] = _v;

    print("Loaded config keys:", ", ".join(sorted(cfg.keys())));

# LUIGI TASKS

class PrepareDoiOrcidIndex(luigi.Task):
    param = luigi.PathParameter(default = "dir/input/downloaded/doi_orcid_index/success.txt");

    def require(self):
        return None;

    def output(self):
        return luigi.LocalTarget(self.param);

    def run(self):
        # index_download_uri = "https://zenodo.org/records/18881876/files/doi_orcid_index_2025.tar.gz?download=1";

        base_dir = Path(__file__).resolve().parent;
        download_path = base_dir / "dir/input/downloaded/doi_orcid_index/doi_orcid_index.tar.gz";
        extract_dir = base_dir / "dir/input/downloaded/doi_orcid_index";
        download_path.parent.mkdir(parents=True, exist_ok=True);

        # download the archive
        cmd = ["wget", "-O", str(download_path), index_download_uri];
        run(cmd, check=True);

        # extract only the CSV files from the nested folder inside the tar.gz
        with tarfile.open(download_path, "r:gz") as tar:
            csv_members = [
                m for m in tar.getmembers()
                if m.name.endswith(".csv") and "/" in m.name  # skip any root-level stray files
            ];
            for member in csv_members:
                # flatten: extract each CSV directly into extract_dir (strip the parent folder)
                member.name = Path(member.name).name;
                tar.extract(member, path=extract_dir);

        # clean up the archive
        download_path.unlink();

        with self.output().open("w") as f:
            f.write("ok\n");

class PrepareCrossref(luigi.Task):
    param = luigi.PathParameter(default = "dir/input/downloaded/crossref/success.txt");

    def requires(self):
        return PrepareDoiOrcidIndex(param="dir/input/downloaded/doi_orcid_index/success.txt");

    def output(self):
        return luigi.LocalTarget(self.param);

    def run(self):
        # downloading Crossref dump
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
        #url = f"https://api.crossref.org/snapshots/monthly/{YYYY}/{MM}/all.json.tar.gz";
        url = crossref_download_uri.format(YYYY=YYYY, MM=MM);

        cmd = ["wget", f'--header={token}', "-O", str(output_path), url];
        run(cmd);

        # TODO write a script calling oc_ds_converter/run/crossref_process.py on downloaded crossref dump
        # run redis in docker
        docker_rm(meta_redis_container);
        run(["docker", "run", "-d", "--name", meta_redis_container, "-p", f"{meta_redis_port}:6379", redis_image]);
        wait_for_port("localhost", meta_redis_port);
        print(f"Redis ready at redis://localhost:{meta_redis_port}");

        now = datetime.now();
        year = now.year;
        month = now.month - 1;
        if month == 0:
            month = 12;
            year -= 1;
        YYYY = str(year);
        MM = f"{month:02d}";
        crossref_dump = f"dir/input/downloaded/crossref/crossref-data-{YYYY}-{MM}.tar.gz";
        # project_root = Path(__file__).resolve().parent.parent / "oc_ds_converter" / "oc_ds_converter";
        project_root = oc_ds_converter_dir;
        dir_downloaded_crossref_location = Path(__file__).resolve().parent / "dir" / "input" / "downloaded" / "crossref" / f"crossref-data-{YYYY}-{MM}";
        dir_converted_location = Path(__file__).resolve().parent / "dir" / "input" / "converted";
        dir_downloaded_index_location = Path(__file__).resolve().parent / "dir" / "input" / "downloaded" / "doi_orcid_index_2025";

        # run ds converter on crossref
        cmd = ["python", "-m", "oc_ds_converter.run.crossref_process", "-cf", str(dir_downloaded_crossref_location), "-out", str(dir_converted_location), "-o", str(dir_downloaded_index_location), "--no-orcid-api", "-r"];
        run(cmd, cwd=project_root);

        # delete downloaded original files 
        shutil.rmtree(dir_downloaded_crossref_location, ignore_errors=True);

        # move and rename files
        converted_dir = Path("dir/input/converted");
        convertedcitations_dir = Path("dir/input/converted_citations");
        meta_dir = Path("dir/input/meta");
        index_dir = Path("dir/input/index");

        meta_dir.mkdir(parents=True, exist_ok=True);
        index_dir.mkdir(parents=True, exist_ok=True);

        existing_indices_meta = [];
        existing_indices_index = [];

        for file in meta_dir.glob("*.csv"):
            match = re.match(r"(\d+)\.csv$", file.name);
            if match:
                existing_indices_meta.append(int(match.group(1)));
        
        next_index_meta = max(existing_indices_meta) + 1 if existing_indices_meta else 0;
        
        for file in index_dir.glob("*.csv"):
            match = re.match(r"(\d+)\.csv$", file.name);
            if match:
                existing_indices_index.append(int(match.group(1)));
        
        next_index_index = max(existing_indices_index) + 1 if existing_indices_index else 0;

        for file in converted_dir.iterdir():
            target = meta_dir / f"{next_index_meta}.csv";
            if file.is_file() and file.suffix == ".csv":
                shutil.move(str(file), str(target));
                next_index_meta += 1;
        
        for file in convertedcitations_dir.iterdir():
            target = index_dir / f"{next_index_index}.csv";
            if file.is_file() and file.suffix == ".csv":
                shutil.move(str(file), str(target));
                next_index_index += 1;

        with self.output().open("w") as f:
            f.write("ok\n");

class PrepareDatacite(luigi.Task):
    param = luigi.PathParameter(default = "dir/input/downloaded/datacite/success.txt");

    def requires(self):
        return PrepareDoiOrcidIndex(param="dir/input/downloaded/doi_orcid_index/success.txt");

    def output(self):
        return luigi.LocalTarget(self.param);

    def run(self):
        # downloading Datacite dump

        # datacite_generate_email_uri = "https://datafiles.datacite.org/datafiles/public-2025";

        email = "";
        password = "";
        imap = "";

        with open("tokens/email.txt", "r", encoding="utf-8") as f:
            lines = f.read().splitlines();
            email = lines[0].strip();
            password = lines[1].strip();
            imap = lines[2].strip();

        base_dir = Path(__file__).resolve().parent;  # directory of this script;
        output_path = base_dir / f"dir/input/downloaded/datacite/datacite.tar";
        output_path.parent.mkdir(parents=True, exist_ok=True);

        max_retries = 3;
        download_success = False;
        output_path = base_dir / "dir/input/downloaded/datacite/datacite.tar";
        output_path.parent.mkdir(parents=True, exist_ok=True);

        for attempt in range(1, max_retries + 1):
            print(f"--- Download attempt {attempt}/{max_retries} ---");

            # fill out and submit the datacite form
            options = Options();
            options.add_argument("--headless");
            options.add_argument("--no-sandbox");
            options.add_argument("--disable-dev-shm-usage");

            driver = webdriver.Chrome(options=options);
            try:
                driver.get(datacite_generate_email_uri);
                wait = WebDriverWait(driver, 20);

                wait.until(EC.presence_of_element_located((By.ID, "email"))).send_keys(email);
                element = driver.find_element(By.ID, "accept_terms");
                driver.execute_script("arguments[0].click();", element);
                element = driver.find_element(By.ID, "submit");
                driver.execute_script("arguments[0].click();", element);
                print("Processing form...");
                time.sleep(30);
                print("Form submitted, waiting for email...");
            finally:
                driver.quit();

            # wait for the email and extract the download link
            time.sleep(60);

            mail = imaplib.IMAP4_SSL(imap);
            mail.login(email, password);
            mail.select("inbox");

            datacite_download_uri = ""
            for email_attempt in range(10):
                _, message_ids = mail.search(None, '(UNSEEN SUBJECT "Datacite Public Data File")');
                ids = message_ids[0].split();
                if ids:
                    _, msg_data = mail.fetch(ids[-1], "(RFC822)");
                    msg = emaillib.message_from_bytes(msg_data[0][1]);
                    body = "";
                    if msg.is_multipart():
                        for part in msg.walk():
                            if part.get_content_type() == "text/plain":
                                body = part.get_payload(decode=True).decode();
                                break;
                    else:
                        body = msg.get_payload(decode=True).decode();

                    for line in body.splitlines():
                        if line.startswith("You can download the file here:"):
                            datacite_download_uri = line.split(":", 1)[1].strip();
                            break;
                    if datacite_download_uri:
                        break;

                print(f"Email not found yet, retrying ({email_attempt+1}/10)...");
                time.sleep(30);

            mail.logout();

            if not datacite_download_uri:
                print("Could not extract Datacite download URI from email, retrying whole process...");
                continue;

            print(f"Got download URI: {datacite_download_uri}");

            cmd = ["wget", "-O", str(output_path), datacite_download_uri];
            result = run(cmd);

            if result.returncode == 0 and output_path.exists() and output_path.stat().st_size > 0:
                download_success = True;
                break;
            else:
                print("Download failed (connection issue or expired token), retrying whole process...");

        tar_path = base_dir / "dir/input/downloaded/datacite/datacite.tar";
        extract_dir = tar_path.parent;

        with tarfile.open(tar_path, "r:") as tar:
            for member in tar.getmembers():
                if member.name.endswith(".jsonl.gz"):
                    member_file = tar.extractfile(member);
                    if member_file is None:
                        continue;
                    
                    # decompress the inner .jsonl.gz
                    with gzip.open(member_file, "rb") as gz:
                        content = gz.read();
                    
                    # derive a unique name from the path to avoid collisions
                    # e.g. dois/updated_2025-01/part_0001.jsonl.gz -> updated_2025-01_part_0001.jsonl
                    parts = Path(member.name).parts;
                    unique_name = "_".join(parts[1:]).replace(".gz", "");  # strip dois/ prefix and .gz
                    out_path = extract_dir / unique_name;
                    
                    out_path.write_bytes(content);
                    print(f"Extracted: {unique_name}");

        
        # run redis in docker
        docker_rm(meta_redis_container);
        run(["docker", "run", "-d", "--name", meta_redis_container, "-p", f"{meta_redis_port}:6379", redis_image]);
        wait_for_port("localhost", meta_redis_port);
        print(f"Redis ready at redis://localhost:{meta_redis_port}");

        # project_root = Path(__file__).resolve().parent.parent / "oc_ds_converter" / "oc_ds_converter";
        project_root = oc_ds_converter_dir;
        dir_downloaded_datacite_location = Path(__file__).resolve().parent / "dir" / "input" / "downloaded" / "datacite";
        dir_converted_location = Path(__file__).resolve().parent / "dir" / "input" / "converted";
        dir_downloaded_index_location = Path(__file__).resolve().parent / "dir" / "input" / "downloaded" / "doi_orcid_index_2025";

        # run ds converter on datacite
        cmd = ["python", "-m", "oc_ds_converter.run.datacite_process", "-dc", str(dir_downloaded_datacite_location), "-out", str(dir_converted_location), "-o", str(dir_downloaded_index_location), "--no-orcid-api", "--no-ror-api", "--no-viaf-api", "--no-wikidata-api", "--no-crossref-api", "-v", "-r"];
        run(cmd, cwd=project_root);

        # delete downloaded original files 
        shutil.rmtree(dir_downloaded_datacite_location, ignore_errors=True);

        # move and rename files
        converted_dir = Path("dir/input/converted");
        convertedcitations_dir = Path("dir/input/converted_citations");
        meta_dir = Path("dir/input/meta");
        index_dir = Path("dir/input/index");

        meta_dir.mkdir(parents=True, exist_ok=True);
        index_dir.mkdir(parents=True, exist_ok=True);

        existing_indices_meta = [];
        existing_indices_index = [];

        for file in meta_dir.glob("*_subject.csv"):
            match = re.match(r"(\d+)_subject\.csv$", file.name);
            if match:
                existing_indices_meta.append(int(match.group(1)));
        
        next_index_meta = max(existing_indices_meta) + 1 if existing_indices_meta else 0;
        
        for file in index_dir.glob("*.csv"):
            match = re.match(r"(\d+)\.csv$", file.name);
            if match:
                existing_indices_index.append(int(match.group(1)));
        
        next_index_index = max(existing_indices_index) + 1 if existing_indices_index else 0;

        for file in converted_dir.iterdir():
            target = meta_dir / f"{next_index_meta}.csv";
            if file.is_file():
                shutil.move(str(file), str(target));
                next_index_meta += 1;
        
        for file in convertedcitations_dir.iterdir():
            target = index_dir / f"{next_index_index}.csv";
            if file.is_file():
                shutil.move(str(file), str(target));
                next_index_index += 1;

        with self.output().open("w") as f:
            f.write("ok\n");

class PrepareJalc(luigi.Task):
    param = luigi.PathParameter(default = "dir/input/downloaded/jalc/success.txt");

    def requires(self):
        return PrepareDoiOrcidIndex(param="dir/input/downloaded/doi_orcid_index/success.txt");

    def output(self):
        return luigi.LocalTarget(self.param);

    def run(self):
        now = datetime.now();
        year = now.year;
        month = now.month - 1;
        if month == 0:
            month = 12;
            year -= 1;
        YYYY = str(year);
        MM = f"{month:02d}";

        # jalc_download_uri = "https://japanlinkcenter.org/tech/rest/jalc_20250801.zip";

        base_dir = Path(__file__).resolve().parent  # directory of this script;
        output_path = base_dir / f"dir/input/downloaded/jalc/jalc-data-{YYYY}-{MM}.zip";
        output_path.parent.mkdir(parents=True, exist_ok=True);

        cmd = ["wget", "-O", str(output_path), jalc_download_uri];
        run(cmd);

        # run redis in docker
        docker_rm(meta_redis_container);
        run(["docker", "run", "-d", "--name", meta_redis_container, "-p", f"{meta_redis_port}:6379", redis_image]);
        wait_for_port("localhost", meta_redis_port);
        print(f"Redis ready at redis://localhost:{meta_redis_port}");

        
        # project_root = Path(__file__).resolve().parent.parent / "oc_ds_converter" / "oc_ds_converter";
        project_root = oc_ds_converter_dir;
        dir_downloaded_jalc_location = Path(__file__).resolve().parent / "dir" / "input" / "downloaded" / "jalc" / f"jalc-data-{YYYY}-{MM}";
        dir_converted_location = Path(__file__).resolve().parent / "dir" / "input" / "converted";
        dir_downloaded_index_location = Path(__file__).resolve().parent / "dir" / "input" / "downloaded" / "doi_orcid_index_2025";

        # run ds converter on jalc
        cmd = ["python", "-m", "oc_ds_converter.run.jalc_process", "-ja", str(dir_downloaded_jalc_location), "-out", str(dir_converted_location), "-o", str(dir_downloaded_index_location), "--no-orcid-api", "-r"];
        run(cmd, cwd=project_root);

        # delete downloaded original files 
        shutil.rmtree(dir_downloaded_jalc_location, ignore_errors=True);

        # move and rename files
        converted_dir = Path("dir/input/converted");
        convertedcitations_dir = Path("dir/input/converted_citations");
        meta_dir = Path("dir/input/meta");
        index_dir = Path("dir/input/index");

        meta_dir.mkdir(parents=True, exist_ok=True);
        index_dir.mkdir(parents=True, exist_ok=True);

        existing_indices_meta = [];
        existing_indices_index = [];

        for file in meta_dir.glob("*.csv"):
            match = re.match(r"(\d+)\.csv$", file.name);
            if match:
                existing_indices_meta.append(int(match.group(1)));
        
        next_index_meta = max(existing_indices_meta) + 1 if existing_indices_meta else 0;
        
        for file in index_dir.glob("*.csv"):
            match = re.match(r"(\d+)\.csv$", file.name);
            if match:
                existing_indices_index.append(int(match.group(1)));
        
        next_index_index = max(existing_indices_index) + 1 if existing_indices_index else 0;

        for file in converted_dir.iterdir():
            target = meta_dir / f"{next_index_meta}.csv";
            if file.is_file():
                shutil.move(str(file), str(target));
                next_index_meta += 1;
        
        for file in convertedcitations_dir.iterdir():
            target = index_dir / f"{next_index_index}.csv";
            if file.is_file():
                shutil.move(str(file), str(target));
                next_index_index += 1;

        with self.output().open("w") as f:
            f.write("ok\n");

class PreparePubmed(luigi.Task):
    param = luigi.PathParameter(default = "dir/input/downloaded/pubmed/success.txt");

    def requires(self):
        return PrepareDoiOrcidIndex(param="dir/input/downloaded/doi_orcid_index/success.txt");

    def output(self):
        return luigi.LocalTarget(self.param);

    def run(self):
        now = datetime.now();
        year = now.year;
        month = now.month - 1;
        if month == 0:
            month = 12;
            year -= 1;
        YYYY = str(year);
        MM = f"{month:02d}";

        # pubmed_download_uri = "https://nih.figshare.com/ndownloader/articles/31920609/versions/1";

        base_dir = Path(__file__).resolve().parent  # directory of this script;
        output_path = base_dir / f"dir/input/downloaded/pubmed/pubmed-data-{YYYY}-{MM}.zip";
        output_path.parent.mkdir(parents=True, exist_ok=True);

        cmd = ["wget", "-O", str(output_path), pubmed_download_uri];
        run(cmd);

        # run redis in docker
        docker_rm(meta_redis_container);
        run(["docker", "run", "-d", "--name", meta_redis_container, "-p", f"{meta_redis_port}:6379", redis_image]);
        wait_for_port("localhost", meta_redis_port);
        print(f"Redis ready at redis://localhost:{meta_redis_port}");

        
        # project_root = Path(__file__).resolve().parent.parent / "oc_ds_converter" / "oc_ds_converter";
        project_root = oc_ds_converter_dir;
        dir_downloaded_pubmed_location = Path(__file__).resolve().parent / "dir" / "input" / "downloaded" / "pubmed" / f"pubmed-data-{YYYY}-{MM}";
        dir_converted_location = Path(__file__).resolve().parent / "dir" / "input" / "converted";
        dir_downloaded_index_location = Path(__file__).resolve().parent / "dir" / "input" / "downloaded" / "doi_orcid_index_2025";

        # run ds converter on pubmed
        cmd = ["python", "-m", "oc_ds_converter.run.pubmed_process", "-ja", str(dir_downloaded_pubmed_location), "-out", str(dir_converted_location), "-o", str(dir_downloaded_index_location), "--no-orcid-api", "-r"];
        run(cmd, cwd=project_root);

        # delete downloaded original files 
        shutil.rmtree(dir_downloaded_pubmed_location, ignore_errors=True);

        # move and rename files
        converted_dir = Path("dir/input/converted");
        convertedcitations_dir = Path("dir/input/converted_citations");
        meta_dir = Path("dir/input/meta");
        index_dir = Path("dir/input/index");

        meta_dir.mkdir(parents=True, exist_ok=True);
        index_dir.mkdir(parents=True, exist_ok=True);

        existing_indices_meta = [];
        existing_indices_index = [];

        for file in meta_dir.glob("*.csv"):
            match = re.match(r"(\d+)\.csv$", file.name);
            if match:
                existing_indices_meta.append(int(match.group(1)));
        
        next_index_meta = max(existing_indices_meta) + 1 if existing_indices_meta else 0;
        
        for file in index_dir.glob("*.csv"):
            match = re.match(r"(\d+)\.csv$", file.name);
            if match:
                existing_indices_index.append(int(match.group(1)));
        
        next_index_index = max(existing_indices_index) + 1 if existing_indices_index else 0;

        for file in converted_dir.iterdir():
            target = meta_dir / f"{next_index_meta}.csv";
            if file.is_file():
                shutil.move(str(file), str(target));
                next_index_meta += 1;
        
        for file in convertedcitations_dir.iterdir():
            target = index_dir / f"{next_index_index}.csv";
            if file.is_file():
                shutil.move(str(file), str(target));
                next_index_index += 1;

        with self.output().open("w") as f:
            f.write("ok\n");

class PrepareOpenaire(luigi.Task):
    param = luigi.PathParameter(default = "dir/input/downloaded/openaire/success.txt");

    def requires(self):
        return PrepareDoiOrcidIndex(param="dir/input/downloaded/doi_orcid_index/success.txt");

    def output(self):
        return luigi.LocalTarget(self.param);

    def run(self):
        now = datetime.now();
        year = now.year;
        month = now.month - 1;
        if month == 0:
            month = 12;
            year -= 1;
        YYYY = str(year);
        MM = f"{month:02d}";

        # openaire_download_uri_1 = "https://zenodo.org/records/7845968/files/openCitations_1.tar?download=1";
        # openaire_download_uri_2 = "https://zenodo.org/records/7845968/files/openCitations_2.tar?download=1";

        base_dir = Path(__file__).resolve().parent  # directory of this script;
        output_path_1 = base_dir / f"dir/input/downloaded/pubmed/openaire1.tar";
        output_path_1.parent.mkdir(parents=True, exist_ok=True);
        output_path_2 = base_dir / f"dir/input/downloaded/pubmed/openaire2.tar";
        output_path_2.parent.mkdir(parents=True, exist_ok=True);

        cmd = ["wget", "-O", str(output_path_1), openaire_download_uri_1];
        run(cmd);

        cmd = ["wget", "-O", str(output_path_2), openaire_download_uri_2];
        run(cmd);

        # run redis in docker
        docker_rm(meta_redis_container);
        run(["docker", "run", "-d", "--name", meta_redis_container, "-p", f"{meta_redis_port}:6379", redis_image]);
        wait_for_port("localhost", meta_redis_port);
        print(f"Redis ready at redis://localhost:{meta_redis_port}");
        
        # project_root = Path(__file__).resolve().parent.parent / "oc_ds_converter" / "oc_ds_converter";
        project_root = oc_ds_converter_dir;
        dir_downloaded_openaire_location = Path(__file__).resolve().parent / "dir" / "input" / "downloaded" / "openaire";
        dir_converted_location = Path(__file__).resolve().parent / "dir" / "input" / "converted";
        dir_downloaded_index_location = Path(__file__).resolve().parent / "dir" / "input" / "downloaded" / "doi_orcid_index_2025";

        # run ds converter on pubmed
        cmd = ["python", "-m", "oc_ds_converter.run.openaire_process", "-cf", str(dir_downloaded_openaire_location), "-out", str(dir_converted_location), "-o", str(dir_downloaded_index_location), "-v"];
        run(cmd, cwd=project_root);

        # delete downloaded original files 
        shutil.rmtree(dir_downloaded_openaire_location, ignore_errors=True);

        # move and rename files
        converted_dir = Path("dir/input/converted");
        convertedcitations_dir = Path("dir/input/converted_citations");
        meta_dir = Path("dir/input/meta");
        index_dir = Path("dir/input/index");

        meta_dir.mkdir(parents=True, exist_ok=True);
        index_dir.mkdir(parents=True, exist_ok=True);

        existing_indices_meta = [];
        existing_indices_index = [];

        for file in meta_dir.glob("*.csv"):
            match = re.match(r"(\d+)\.csv$", file.name);
            if match:
                existing_indices_meta.append(int(match.group(1)));
        
        next_index_meta = max(existing_indices_meta) + 1 if existing_indices_meta else 0;
        
        for file in index_dir.glob("*.csv"):
            match = re.match(r"(\d+)\.csv$", file.name);
            if match:
                existing_indices_index.append(int(match.group(1)));
        
        next_index_index = max(existing_indices_index) + 1 if existing_indices_index else 0;

        for file in converted_dir.iterdir():
            target = meta_dir / f"{next_index_meta}.csv";
            if file.is_file():
                shutil.move(str(file), str(target));
                next_index_meta += 1;
        
        for file in convertedcitations_dir.iterdir():
            target = index_dir / f"{next_index_index}.csv";
            if file.is_file():
                shutil.move(str(file), str(target));
                next_index_index += 1;

        with self.output().open("w") as f:
            f.write("ok\n");

class PrepareZotero(luigi.Task):
    param = luigi.PathParameter(default = "dir/input/downloaded/zotero/success.txt");

    def requires(self):
        return PrepareDoiOrcidIndex(param="dir/input/downloaded/doi_orcid_index/success.txt");

    def output(self):
        return luigi.LocalTarget(self.param);

    def run(self):
        # TODO: ask what I'm supposed to do with this - supposedly it can be used for crowdsourcing

        with self.output().open("w") as f:
            f.write("ok\n");

class Preprocess(luigi.Task):
    param1 = luigi.PathParameter(default = "dir/temp/index-preprocessed/success.txt");
    param2 = luigi.PathParameter(default = "dir/temp/meta-preprocessed/success.txt");

    def output(self):
        return [
            luigi.LocalTarget(self.param1),
            luigi.LocalTarget(self.param2)
        ];

    def requires(self):
        return PrepareJalc(default = "dir/input/downloaded/jalc/success.txt");

    def run(self):
        # TODO: run trim input on meta input
        cmd = ["python" "trim_input.py"];
        run(cmd);

        split_large_csvs(Path("dir/input/meta"));

        # preprocess in sparql
        if(preprocess_storage_type == "sparql"):
            try:
                # parsing the sparql endpoint
                u = urlparse(preprocess_sparql_endpoint);
                host = u.hostname or "localhost";
                port = u.port or (443 if u.scheme == "https" else 80);

                parts = [p for p in (u.path or "").split("/") if p];
                if not parts:
                    raise ValueError(f"Cannot determine dataset from endpoint path: {preprocess_sparql_endpoint}");
                
                if parts[-1].lower() in ("sparql", "query"):
                    if len(parts) < 2:
                        raise ValueError(f"Endpoint path too short to infer dataset: {preprocess_sparql_endpoint}");
                    dataset = parts[-2];
                else:
                    dataset = parts[-1];

                if host not in ("localhost", "127.0.0.1"): 
                    print(f"Endpoint host is '{host}'. This script exposes Fuseki on the local machine; \n please access it via http://localhost:{port}/{dataset}/sparql");

                # running fuseki container in docker
                docker_rm(fuseki_container);
                run(["docker", "run", "-d", "--name", fuseki_container, "-p", f"{port}:3030", fuseki_image, "--mem", f"/{dataset}"]);
                wait_for_port("localhost", port);
                print(f"Fuseki ready at http://localhost:{port}/{dataset}/sparql (requested: {preprocess_sparql_endpoint})");

                # running preprocess for meta and index
                cmd = ["python", preprocess_dir, input_dir + "/meta", temp_dir + "/meta-preprocessed", "--storage-type", "sparql", "--sparql-endpoint", preprocess_sparql_endpoint];
                run(cmd);
                print("Input for meta preprocessed");
                src = Path("dir/input/index");
                dst = Path("dir/temp/index-preprocessed");
                dst.mkdir(parents=True, exist_ok=True);

                for f in src.glob("*.csv"):
                    shutil.copy(str(f), str(dst / f.name));
                print("Input for index preprocessed.");
            finally:
                docker_rm(fuseki_container);
        # preprocess in redis
        elif(preprocess_storage_type == "redis"):
            try:
                # running redis in docker
                docker_rm(redis_container);
                run(["docker", "run", "-d", "--name", redis_container, "-p", f"{preprocess_redis_port}:6379", redis_image]);
                wait_for_port("localhost", preprocess_redis_port);
                print(f"Redis ready at redis://localhost:{preprocess_redis_port}");

                #running preprocess for meta and index
                cmd = ["python", preprocess_dir, input_dir + "/meta", temp_dir + "/meta-preprocessed", "--storage-type", "redis", "--redis-db", preprocess_redis_db_number];
                run(cmd);
                print("Input for meta preprocessed");
                src = Path("dir/input/index");
                dst = Path("dir/temp/index-preprocessed");
                dst.mkdir(parents=True, exist_ok=True);

                for f in src.glob("*.csv"):
                    shutil.copy(str(f), str(dst / f.name));
                print("Input for index preprocessed.");
            finally:
                docker_rm(redis_container);
        
        else:
            print("Incorrect value for preprocess_storage_type");
        
        for tgt in self.output():
            with tgt.open("w") as f:
                f.write("ok\n");

class Validation(luigi.Task):
    param1 = luigi.PathParameter(default = "dir/temp/index-validated/success.txt");
    param2 = luigi.PathParameter(default = "dir/temp/meta-validated/success.txt");

    def requires(self):
        return Preprocess(param1 = "dir/temp/index-preprocessed/success.txt", param2 = "dir/temp/meta-preprocessed/success.txt");

    def output(self):
        return [
            luigi.LocalTarget(self.param1),
            luigi.LocalTarget(self.param2)
        ]

    def run(self):
        # prune id data from index-preprocessed
        CSV_DIR = Path("dir/temp/index-preprocessed");
        COLUMNS_TO_KEEP = ["citing", "cited"];
        RENAME_MAP = {"citing": "citing_id", "cited": "cited_id"};

        for csv_file in CSV_DIR.glob("*.csv"):
            df = pd.read_csv(csv_file);
            keep = [c for c in COLUMNS_TO_KEEP if c in df.columns];
            if not keep:
                continue;

            df = df[keep].rename(columns=RENAME_MAP);
            df.to_csv(csv_file, index=False);

        # validation of meta
        meta_in = Path("dir/temp/meta-preprocessed");
        meta_val_dir = Path(temp_dir) / "meta-validated" / "validation";
        meta_out_dir = Path(temp_dir) / "meta-validated";
        meta_val_dir.mkdir(parents=True, exist_ok=True);
        meta_map = {};

        counter = 0;
        for file in sorted(meta_in.iterdir()):
            if not (file.is_file() and file.suffix.lower() == ".csv"):
                continue;

            # snapshot "before"
            before = set(sorted(meta_val_dir.glob("out_validate_meta*.json")));

            # run validator
            if validation_type == 0:
                v = Validator(str(file), str(meta_val_dir));
            elif validation_type == 1:
                v = Validator(str(file), str(meta_val_dir), use_meta_endpoint=True);
            elif validation_type == 2:
                v = Validator(str(file), str(meta_val_dir), verify_id_existence=False);
            else:
                raise ValueError(f"Unknown validation_type={validation_type}");
            v.validate();

            time.sleep(0.05);

            # detect the JSON that appeared
            after = sorted(meta_val_dir.glob("out_validate_meta*.json"));
            new_jsons = [p for p in after if p not in before];
            json_path = max(new_jsons, key=lambda p: p.stat().st_mtime) if new_jsons else None;

            # parse bad rows from JSON
            bad_rows = set();
            if json_path and json_path.exists():
                try:
                    doc = json.loads(json_path.read_text(encoding="utf-8"));
                    if isinstance(doc, list):
                        for entry in doc:
                            pos = entry.get("position") or {};
                            table = pos.get("table");
                            if isinstance(table, dict):
                                for row_key in table.keys():
                                    try:
                                        bad_rows.add(int(row_key));
                                    except (ValueError, TypeError):
                                        pass;
                except Exception as e:
                    print(f"Could not parse {json_path}: {e}");


            meta_map[file] = {"json": json_path, "bad_rows": bad_rows};
            counter += 1;
            print(f"Validated META file no. {counter}: {file.name} → "
                f"JSON: {json_path.name if json_path else '??'}, bad rows: {len(bad_rows)}");

        # validation of index
        index_in = Path("dir/temp/index-preprocessed");
        index_val_dir = Path(temp_dir) / "index-validated" / "validation";
        index_out_dir = Path(temp_dir) / "index-validated";
        index_val_dir.mkdir(parents=True, exist_ok=True);
        index_map = {};

        counter = 0;
        for file in sorted(index_in.iterdir()):
            if not (file.is_file() and file.suffix.lower() == ".csv"):
                continue;

            before = set(sorted(index_val_dir.glob("out_validate_cits*.json")));

            if validation_type == 0:
                v = Validator(str(file), str(index_val_dir));
            elif validation_type == 1:
                v = Validator(str(file), str(index_val_dir), use_meta_endpoint=True);
            elif validation_type == 2:
                v = Validator(str(file), str(index_val_dir), verify_id_existence=False);
            else:
                raise ValueError(f"Unknown validation_type={validation_type}");
            v.validate();

            time.sleep(0.05);

            after = sorted(index_val_dir.glob("out_validate_cits*.json"));
            new_jsons = [p for p in after if p not in before];
            json_path = max(new_jsons, key=lambda p: p.stat().st_mtime) if new_jsons else None;

            # parse bad rows from JSON
            bad_rows = set();
            if json_path and json_path.exists():
                try:
                    doc = json.loads(json_path.read_text(encoding="utf-8"));
                    if isinstance(doc, list):
                        for entry in doc:
                            pos = entry.get("position") or {};
                            table = pos.get("table");
                            if isinstance(table, dict):
                                for row_key in table.keys():
                                    try:
                                        bad_rows.add(int(row_key));
                                    except (ValueError, TypeError):
                                        pass;
                except Exception as e:
                    print(f"Could not parse {json_path}: {e}");


            index_map[file] = {"json": json_path, "bad_rows": bad_rows};
            counter += 1;
            print(f"Validated INDEX file no. {counter}: {file.name} → "
                f"JSON: {json_path.name if json_path else '??'}, bad rows: {len(bad_rows)}");

        # elimination of incorrect entries
        if validation_elimination == "file":
            print("Validation elimination mode: FILE");

            # META
            meta_out_dir.mkdir(parents=True, exist_ok=True);
            for csv_path, info in meta_map.items():
                if info["bad_rows"]:
                    print(f"Skipping META file (has errors): {csv_path.name}");
                else:
                    shutil.copyfile(csv_path, meta_out_dir / csv_path.name);
                    print(f"Copied META file: {csv_path.name}");

            # INDEX
            index_out_dir.mkdir(parents=True, exist_ok=True);
            for csv_path, info in index_map.items():
                if info["bad_rows"]:
                    print(f"Skipping INDEX file (has errors): {csv_path.name}");
                else:
                    shutil.copyfile(csv_path, index_out_dir / csv_path.name);
                    print(f"Copied INDEX file: {csv_path.name}");

        elif validation_elimination == "line":
            print("Validation elimination mode: LINE");

            # META
            meta_out_dir.mkdir(parents=True, exist_ok=True);
            for csv_path, info in meta_map.items():
                df = pd.read_csv(csv_path);
                if info["bad_rows"]:
                    df = df.drop(index=[r for r in info["bad_rows"] if 0 <= r < len(df)]);
                    print(f"Wrote META filtered CSV: {csv_path.name} (removed {len(info['bad_rows'])} lines)");
                else:
                    print(f"Copied META CSV without changes: {csv_path.name}");
                df.to_csv(meta_out_dir / csv_path.name, index=False);

            # INDEX
            index_out_dir.mkdir(parents=True, exist_ok=True);
            for csv_path, info in index_map.items():
                df = pd.read_csv(csv_path);
                if info["bad_rows"]:
                    df = df.drop(index=[r for r in info["bad_rows"] if 0 <= r < len(df)]);
                    print(f"Wrote INDEX filtered CSV: {csv_path.name} (removed {len(info['bad_rows'])} lines)");
                else:
                    print(f"Copied INDEX CSV without changes: {csv_path.name}");
                df.to_csv(index_out_dir / csv_path.name, index=False);
        
        elif validation_elimination == "workflow":
            print("Validation elimination mode: WORKFLOW");
            errors = []

            # META
            meta_out_dir.mkdir(parents=True, exist_ok=True);
            for csv_path, info in meta_map.items():
                df = pd.read_csv(csv_path);
                if info["bad_rows"]:
                    errors.append(f"META {csv_path.name}: {len(info['bad_rows'])} bad rows")
                else:
                    print(f"Copied META CSV without changes: {csv_path.name}");
                    df.to_csv(meta_out_dir / csv_path.name, index=False);

            # INDEX
            index_out_dir.mkdir(parents=True, exist_ok=True);
            for csv_path, info in index_map.items():
                df = pd.read_csv(csv_path);
                if info["bad_rows"]:
                    errors.append(f"INDEX {csv_path.name}: {len(info['bad_rows'])} bad rows");
                else:
                    print(f"Copied INDEX CSV without changes: {csv_path.name}");
                    df.to_csv(index_out_dir / csv_path.name, index=False);

            if errors:
                raise RuntimeError("Validation failed:\n" + "\n".join(errors));

        else:
            print(f"Validation elimination mode: NONE (validation_elimination={validation_elimination!r})");
        
        for tgt in self.output():
            with tgt.open("w") as f:
                f.write("ok\n");

class OCMetaCsv(luigi.Task):
    param = luigi.PathParameter(default = "dir/output/meta/ocmetacsv_output/success.txt");

    def requires(self):
        return Validation(param1 = "dir/temp/index-validated/success.txt", param2 = "dir/temp/meta-validated/success.txt");

    def output(self):
        return luigi.LocalTarget(self.param);

    def run(self):
        cmd = ["python", "simulate_meta_process.py"];
        run(cmd);

        with self.output().open("w") as f:
            f.write("ok\n");

class Meta2Redis(luigi.Task):
    param = luigi.PathParameter(default = "dir/temp/meta2redis.txt");

    def requires(self):
        return OCMetaCsv(param="dir/output/meta/ocmetacsv_output/success.txt");

    def output(self):
        return luigi.LocalTarget(self.param)

    def run(self):
        # run redis in docker
        docker_rm(meta_redis_container);
        run(["docker", "run", "-d", "--name", meta_redis_container, "-p", f"{meta_redis_port}:6379", redis_image]);
        wait_for_port("localhost", meta_redis_port);
        print(f"Redis ready at redis://localhost:{meta_redis_port}");

        # run meta2redis
        cmd = ["python", meta2redis_dir, "--dump", meta_output_dir + "/ocmetacsv_output"];
        run(cmd);

        with self.output().open("w") as f:
            f.write("ok\n");

class OCIndexCNC(luigi.Task):
    param = luigi.PathParameter(default = "dir/temp/index_cnc/ocindex-data/success.txt");

    def requires(self):
        return Meta2Redis(param = "dir/temp/meta2redis.txt");

    def output(self):
        return luigi.LocalTarget(self.param);

    def run(self):
        # runtime generation of config.ini
        YAML_IN  = Path("config.yaml");
        INI_OUT  = Path(oc_index_config_dir);
        cfg = yaml.safe_load(YAML_IN.read_text(encoding="utf-8")) or {};
        ini = ConfigParser(interpolation=None, delimiters=("="));
        ini.optionxform = str;

        # mapping config.yaml to config.ini
        KEY_MAP = {
            # IDENTIFIER 
            "index_identifier_pmid" : ("identifier", "pmid"),
            "index_identifier_doi" : ("identifier", "doi"),
            "index_identifier_omid" : ("identifier", "omid"),

            # LOGGING 
            "index_logging_verbose": ("logging", "verbose"),

            # DUMP
            "index_dump_output": ("dump", "output"),

            # REDIS
            "index_redis_host": ("redis", "host"),
            "index_redis_port": ("redis", "port"),
            "index_redis_batch_size": ("redis", "batch_size"),

            # CNC
            "index_cnc_orcid": ("cnc", "orcid"),
            "index_cnc_lookup": ("cnc", "lookup"),
            "index_cnc_use_api": ("cnc", "use_api"),
            "index_cnc_services": ("cnc", "services"),
            "index_cnc_identifiers": ("cnc", "identifiers"),
            "index_cnc_br_ids": ("cnc", "br_ids"),
            "index_cnc_ra_ids": ("cnc", "ra_ids"),
            "index_cnc_db_cits": ("cnc", "db_cits"),
            "index_cnc_db_omid": ("cnc", "db_omid"),
            "index_cnc_db_br": ("cnc", "db_br"),
            "index_cnc_db_ra": ("cnc", "db_ra"),

            # CNC SERVICE TEMPLATE
            "index_cnc_service_template_prefix": ("CNC_SERVICE_TEMPLATE", "prefix"),
            "index_cnc_service_template_parser": ("CNC_SERVICE_TEMPLATE", "parser"),
            "index_cnc_service_template_source": ("CNC_SERVICE_TEMPLATE", "source"),
            "index_cnc_service_template_agent": ("CNC_SERVICE_TEMPLATE", "agent"),
            "index_cnc_service_template_baseurl": ("CNC_SERVICE_TEMPLATE", "baseurl"),
            "index_cnc_service_template_idbaseurl": ("CNC_SERVICE_TEMPLATE", "idbaseurl"),
            "index_cnc_service_template_service": ("CNC_SERVICE_TEMPLATE", "service"),
            "index_cnc_service_template_datasource": ("CNC_SERVICE_TEMPLATE", "datasource"),
            "index_cnc_service_template_identifier": ("CNC_SERVICE_TEMPLATE", "identifier"),

            # INDEX
            "index_index_prefix": ("INDEX", "prefix"),
            "index_index_parser": ("INDEX", "parser"),
            "index_index_validator": ("INDEX", "validator"),
            "index_index_source": ("INDEX", "source"),
            "index_index_agent": ("INDEX", "agent"),
            "index_index_baseurl": ("INDEX", "baseurl"),
            "index_index_idbaseurl": ("INDEX", "idbaseurl"),
            "index_index_service": ("INDEX", "service"),
            "index_index_datasource": ("INDEX", "datasource"),
            "index_index_db": ("INDEX", "db"),
            "index_index_identifier": ("INDEX", "identifier")
        }

        # application of mapped overrides
        errors = []
        for yaml_path, (section, key) in KEY_MAP.items():
            val = get_nested_yaml(cfg, yaml_path, default=None)
            if val is None:
                continue
            ini.setdefault(section, {})
            ini[section][key] = str(val)

        # write config.ini
        INI_OUT.parent.mkdir(parents=True, exist_ok=True)
        with INI_OUT.open("w", encoding="utf-8") as f:
            ini.write(f, space_around_delimiters=False)

        # run cnc.py
        cmd = ["python", oc_index_cnc_dir, "--input", input_dir + "/index", "--intype", "CSV", "-c", "INDEX", "-s", index_service, "--output", temp_dir + "/index_cnc", "--processes", str(index_cnc_processes)];
        run(cmd);

        with self.output().open("w") as f:
            f.write("ok\n");

class OCIndexCits2Redis(luigi.Task):
    param = luigi.PathParameter(default = "dir/temp/index_cits2redis/success.txt");

    def requires(self):
        return OCIndexCNC(param = "dir/temp/index_cnc/ocindex-data/success.txt");

    def output(self):
        return luigi.LocalTarget(self.param);

    def run(self):
        # run cits2redis.py
        now = datetime.now()
        dump = "dir/temp/index_cnc/ocindex-data/data/rdf/" + now.strftime("%Y") + "/" + now.strftime("%m");
        cmd =["python", oc_index_cits2redis_dir, "--dump", dump, "--intype", "TTL"];
        run(cmd);

        with self.output().open("w") as f:
            f.write("ok\n");

class OCIndexDump(luigi.Task):
    param = luigi.PathParameter(default = "dir/output/index/success.txt");

    def requires(self):
        return OCIndexCits2Redis(param = "dir/temp/index_cits2redis/success.txt");

    def output(self):
        return luigi.LocalTarget(self.param);

    def run(self):
        # run dump_index.py
        cmd = ["python", oc_index_dumpindex_dir, "-d", index_date, "--workers", str(index_dumpindex_workers)];
        run(cmd);

        with self.output().open("w") as f:
            f.write("ok\n");

# MAIN
if __name__ == "__main__":
    freeze_support();

    parser = argparse.ArgumentParser(add_help=True);
    parser.add_argument(
        "--local-scheduler",
        action="store_true",
        help="Use Luigi's local in-process scheduler instead of a central luigid.",
    );
    args, _unknown = parser.parse_known_args();

    load_config();

    tasks_to_run = [
        PrepareDoiOrcidIndex(),
        #PrepareCrossref(),
        #PrepareJalc(),
        #PrepareDatacite(),
        #PreparePubmed(),
        #PrepareOpenaire(),
        #PrepareZotero(),
        Preprocess(),
        Validation(),
        #DatabaseSwitchOn(),
        #OCMeta(),
        OCMetaCsv(),
        Meta2Redis(),
        OCIndexCNC(),
        OCIndexCits2Redis(),
        OCIndexDump()#,
        #VirtuosoDump(),
        #CleanUp()
    ];

    try:
        ok = luigi.build(
            tasks_to_run,
            workers=1,
            local_scheduler=bool(args.local_scheduler),
            scheduler_host="127.0.0.1",
            scheduler_port=8082,
            detailed_summary=True
        );

        if ok:
            notify("Workflow Status", "Workflow finished.", True);
            raise SystemExit(0);
        else:
            notify("Workflow Status", "Workflow finished.", False);
            raise SystemExit(1);

    except Exception as e:
        notify("Workflow Status", f"Workflow finished:\n{str(e)}", False);
        raise;