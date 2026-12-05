"""Where the operators layer puts our modules inside the docling-pipelines image.

Shared by the layer (this package) and the image's DOCPIPE_CUSTOM_OPERATORS
env (//ingestion/docpipe), so the two can't drift apart.
"""

OPERATORS_DIR = "/opt/docpipe-operators"
