# oc_workflow
The tasks currently performed by this software are:
1. running the main workflow of creating the OpenCitations Index and Meta datasets from scratch; starting from downloading the source data from e.g. Crossref and OpenAIRE, converting the data to a format accepted by OpenCitations using [oc_ds_converter](https://github.com/opencitations/oc_ds_converter), validating the data using [oc_validator](https://github.com/opencitations/oc_validator), before running the scripts of [Meta](https://github.com/opencitations/oc_meta) and [Index](https://github.com/opencitations/index).
2. running the separate patches workflow (currently limited to [oc_alignoa](https://github.com/opencitations/oc_alignoa)), enriching the created datasets with additional information.


### Launch the main workflow
The workflow can be launched from CLI with the following command, executed from inside the main directory:
```
python workflow.py --local-scheduler
```
Where:
* '--local-scheduler' is an optional flag to use Luigi's local scheduler instead of Luigi's central scheduler. To use the central scheduler with Luigi's frontend web-app, remove the flag and run Luigi in a separate terminal window before running the script.

### Launch the patches workflow
The workflow can be launched from CLI with the following command, executed from inside the main directory:
```
python workflow_patches.py --local-scheduler
```
Where:
* '--local-scheduler' is an optional flag to use Luigi's local scheduler instead of Luigi's central scheduler. To use the central scheduler with Luigi's frontend web-app, remove the flag and run Luigi in a separate terminal window before running the script.

### Layout
```
opencitations/
├── oc_workflow/        # this repository
├── oc_ds_converter/
├── oc_meta/
├── index/
└── oc_alignoa/
```
The workflow locates the other necessary repositories through relative paths (for example ../oc_meta), so, by default, all five must sit side by side in the same parent folder. The parent folder’s name doesn’t matter. The layout can be changed if the directories are changed in the configuration file.

### Config
The configuration file [config.yaml](https://github.com/krzywonos/oc_workflow/blob/main/config.yaml) contains all the configurable variables for the workflow script, as well as the scripts called from within the scripts, either passed as arguments or by way of creating a configuration file at runtime. The variables in the configuration file are organised per-script and are commented to provide information on what they represent.

### Optional input
The zipped JSON files from previous Meta dumps can be added to dir/input/meta-import to be imported to the database of Meta before processing.

### Requirements
To install third-party packages necessary to run the workflow scripts, run:
```
pip install luigi pandas PyYAML ruamel.yaml selenium oc_validator
```

The workflow relies on other OpenCitations' repositories - by default they are to be structured as seen in the [Layout](###Layout) section.

Additionally, the script requires running Docker (for database containers), uv (to run Meta and Index scripts), Poetry (for oc_alignoa) and wget (for downloading source dumps).