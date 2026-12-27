# Stagefit privacy and support

Stagefit 0.2.0 runs in a browser tab. Its Chrome toolbar action opens the bundled page. It requests no website access and does not inspect other tabs, cookies or browsing history.

Selected files are read in a local browser worker. The estimator uses timing, task and stage identifiers, status and spill counters. It does not send log contents to a server, write them to browser storage or include raw event lines in CSV downloads. Closing the tab discards the session. Exported files remain wherever you save them.

The hosted app must first download its static assets. The hosting service may receive standard web request metadata. Following links to GitHub or the portfolio opens those services. The unpacked extension can run offline. Always follow your employer's policy for handling logs.

For support, open a [GitHub issue](https://github.com/ash1sh95/databricks-insight-agent/issues) with the version, browser and a minimal synthetic reproducer. Do not post real event logs, account details, personal data, workspace identifiers or credentials.
