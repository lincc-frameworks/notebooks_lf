# AmSC Data Catalog

## populate_amsc.py

This registers the same data.lsdb.io catalogs as `scripts/from_catalogs_json.py` in
[registry.lsdb.io](https://github.com/astronomy-commons/registry.lsdb.io) in the HATS/LSDB public catalog of
an AmSC data catalog, through the AmSC API. It writes no resource files. Everything goes under a `uw`
`scientificWork` for the data.lsdb.io source. Each data.lsdb.io folder (e.g. `Gaia`) becomes an
`artifactCollection` under it, each catalog an `artifactCollection` named after its `catalog.json` id, and
each of its HATS tables (primary catalog, margins and indexes) an `artifact`.

It needs Python 3.12 or newer. It uses `amsc-client`, which isn't on PyPI: the
[requirements file](requirements.txt) lists it with the GitLab registries that host it and its AmSC
dependencies. From this folder:

```
pip install -r requirements.txt
```

Then, with the local AmSC data catalog running:

```
export AMSC_TOKEN=$(<amsc-data-catalog-local>/scripts/get-token.sh)
python populate_amsc.py --dry_run   # print what would be registered
python populate_amsc.py             # register new catalogs
python populate_amsc.py --update    # also update the ones already registered
python populate_amsc.py --update --prune   # and delete the ones no longer on data.lsdb.io
```

To refresh after data.lsdb.io changes, pull it first, then run with `--update --prune`. Pruning is skipped if
any catalog fails to be read or registered, since it would delete it, and it can't be combined with `--only`.
To register some catalogs only, pass their ids with `--only`, comma-separated.

### Pointing to the production environment

To register into the production AmSC data catalog, instead of the local one, set its API URL and a token it issues:

```
export AMSC_API=https://api.genesis.americansciencecloud.org/api/current   # or pass --api
export AMSC_TOKEN=<token>
python populate_amsc.py --update
```

`get-token.sh` only works locally. A deployed AmSC has an OIDC gateway in front of the API, so use the token
that environment issues. Be careful with `--prune` there, since it deletes entities.
