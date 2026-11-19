# Volume admission

`storage.py` reserves bounded capacity on the volumes used by historical archive and restore operations. The owning operation retains its reservation through native child execution and publication.
