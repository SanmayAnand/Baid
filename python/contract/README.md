# python/contract/

`openapi.yaml` is a copy of the server's `api/openapi.yaml`, pinned so the SDK states which
version of the contract it was written against and can move to its own repository unchanged.

`tests/test_contract.py` fails when this copy differs from `api/openapi.yaml`, and when the
models in `src/baid/models.py` disagree with it on a field's name, whether it is required,
its type, or an enumeration's known values. To take up a contract change:

1. copy `api/openapi.yaml` over `python/contract/openapi.yaml`;
2. update `src/baid/models.py` until `pytest tests/test_contract.py` passes.

The Python CI job also runs when `api/openapi.yaml` changes, so a server-side contract change
without the matching SDK change fails CI.
