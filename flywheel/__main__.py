from shared.preview import preview
from .stage import inspect_inputs


if __name__ == "__main__":
    preview(inspect_inputs, "run_id", "candidate_id", "request_id")
