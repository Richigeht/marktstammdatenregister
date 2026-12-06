# BESS Atlas

A public explorer of German battery storage registrations from the Bundesnetzagentur's Marktstammdatenregister. Visitors compare power, capacity, operating status, technology, geography, and operators, then inspect or export matching plants.

The Python ETL imports the source bulk XML into DuckDB. Public web exports contain only mapped records with rounded, approximate coordinates. An asset count means a registry unit, not necessarily a unique physical site. Missing values are unknown, never confirmed zero. The whole registry and the mapped public subset are different scopes.

The Atlas uses Astro, ECharts, and Leaflet and is hosted at [bess-atlas.yeah-cool.io](https://bess-atlas.yeah-cool.io) through GitHub Pages with daily data refreshes. The same static output supports container hosting. DuckDB and Streamlit support local analysis.
