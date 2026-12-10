
{% macro generate_bigint_sk(columns) %}

    (
        (
            'x' || SUBSTRING(
                MD5(
                    CONCAT_WS(
                        '||',
                        {% for column in columns %}
                            COALESCE(CAST({{ column }} AS TEXT), '<NULL>')
                            {% if not loop.last %},{% endif %}
                        {% endfor %}
                    )
                ),
                1,
                16
            )
        )::bit(64)::bigint
        & 9223372036854775807
    )

{% endmacro %}
