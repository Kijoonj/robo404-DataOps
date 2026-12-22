"""Team 4. Finalize runs, propose one change and compare the repeated run."""
import os
import sys

# Spark workers must run the same Python as the driver, even when the venv is not activated.
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
