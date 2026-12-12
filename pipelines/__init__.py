"""Local batch transforms, the Spark gold runner, and synthetic dataset generators.

The order rules and the dataset generators use the Python standard library.
``glue_gold_orders`` imports PySpark. ``glue_airports_generate_day`` imports
boto3 only when it uploads one raw day. The dataset generators do not.
"""
