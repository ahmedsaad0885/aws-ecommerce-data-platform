"""Local batch transforms, the Spark gold runner, and synthetic dataset generators.

The order rules and the dataset generators use the Python standard library.
``glue_gold_orders`` imports PySpark. ``airports_map_export`` imports Spark and
boto3 only inside the Glue entry, not when the module is imported. Nothing
here calls the network at import time.
"""
