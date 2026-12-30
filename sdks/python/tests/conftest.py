import os

# The tests must not write to the query history of who runs them
os.environ.setdefault("WVLET_HISTORY", "off")
