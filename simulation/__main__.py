from shared.cli import main
from .stage import inspect_inputs


if __name__ == "__main__":
    main("simulation", inspect_inputs, "request_id")
