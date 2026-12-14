# Handling Errors

:::{admonition} You Will Learn:
:class: note
- How errors are raised before a request is submitted
- How errors are reported for individual samples after submission
- How to check whether a result is valid before accessing it
:::

Errors can occur at several stages of a ServiceX request: before submission, during transformation, or when retrieving results.

## Errors Before Submission

Errors detected before submission raise an exception immediately and nothing is sent to the backend:

- If the request cannot be parsed, a `ValidationError` is raised.
- If the request contains invalid values, an appropriate exception (`ValueError`, `RuntimeError`, `TypeError`, or `NameError`) is raised.
- If the authentication information in the `.servicex` or `servicex.yaml` file is incorrect, an `AuthorizationError` is raised.

## Errors During Transformation

Sometimes errors occur during the transformation on the backend, where the client cannot check for them beforehand. An example is trying to open a container in an xAOD that is not there. When a transform fails, is canceled, completes with failed files or fails with `Bad Dataset`, `deliver()` prints the most recent error messages from the server under the error, followed by the command that shows the rest:

```text
ERROR    Transform "my sample" completed with failures: 3/10 files failed.
ERROR    Most recent log messages from ServiceX for 'my sample':
         2026-12-04 12:00:01 ERROR [science] Failed to transform input file root://...
             Traceback (most recent call last):
             ...
             KeyError: 'AnalysisElectrons'
ERROR    See all log messages: servicex transforms logs 1b5e8b1c-... --level ERROR
```

For a `Bad Dataset` failure, the messages come from the DID finder that looked up the dataset, and the command is `servicex datasets logs <dataset_id>`.

The [`servicex transforms logs`](https://tryservicex.org/reference/command_line.html) command can filter by level, component and time, follow a running transform, and print JSON. The same records are available from Python:

```python
from servicex.servicex_client import ServiceXClient

client = ServiceXClient()
for record in client.iter_transform_logs(request_id, level="ERROR"):
    print(record.timestamp, record.component, record.message)
    if record.log_body:
        print(record.log_body)

page = client.get_dataset_logs(dataset_id, level="WARNING")  # one page, with pagination fields
```
Use `client.supports_log_api()` to check whether a server provides logs.

## Errors After Submission

When `deliver()` returns, each sample's result is a `GuardList`. A `GuardList` behaves like a normal list when the sample succeeded, but raises a `ReturnValueException` if accessed after a failure. This allows successful results to be accessed while failed ones are flagged.

The validity of a result can be checked before accessing it:

```python
results = deliver(spec)
for name, result in results.items():
    if result.valid():
        # process result
    else:
        # handle failure
```

Common causes of post-submission errors include canceled or failed transformations, incomplete file processing, and download failures (such as insufficient disk space or connection problems). In all cases, failed results are not cached — resubmitting will send a new transformation request.
