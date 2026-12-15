{#- Great-circle distance in km (haversine), the same formula as streaming/ais.py. -#}
{% macro distance_km(lat1, lon1, lat2, lon2) -%}
    2 * 6371.0 * asin(sqrt(
        pow(sin(radians({{ lat2 }} - {{ lat1 }}) / 2), 2)
        + cos(radians({{ lat1 }})) * cos(radians({{ lat2 }}))
        * pow(sin(radians({{ lon2 }} - {{ lon1 }}) / 2), 2)
    ))
{%- endmacro %}
