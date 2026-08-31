# DBmaps 0.1.1

* Fixed key matching validation in `create_join_plan()` to correctly raise an error when selected aggregations do not align with inferred join keys.
* Improved data-driven join key inference in `generate_aggregation_code()`.