{#
  Regex notes for Snowflake: inside '...' a backslash must be doubled ('\\s'),
  otherwise '\s' is read as the letter s.
#}

{# Replace accented Latin letters (both cases) with their base letter. #}
{% macro remove_accents(column) -%}
    {%- set groups = {
        'a': 'áàảãạăắằẳẵặâấầẩẫậäåāą',
        'c': 'çćč',
        'd': 'đď',
        'e': 'éèẻẽẹêếềểễệëēęě',
        'g': 'ğ',
        'i': 'íìỉĩịîïī',
        'l': 'ł',
        'n': 'ñńň',
        'o': 'óòỏõọôốồổỗộơớờởỡợöøō',
        'r': 'ř',
        's': 'śšş',
        't': 'ťţ',
        'u': 'úùủũụưứừửữựûüūů',
        'y': 'ýỳỷỹỵÿ',
        'z': 'źżž'
    } -%}
    {%- set ns = namespace(accented='', plain='') -%}
    {%- for base, letters in groups.items() -%}
        {%- set ns.accented = ns.accented ~ letters ~ (letters | upper) -%}
        {%- set ns.plain = ns.plain ~ (base * (letters | length)) ~ ((base | upper) * (letters | length)) -%}
    {%- endfor -%}
    translate({{ column }}, '{{ ns.accented }}', '{{ ns.plain }}')
{%- endmacro %}

{# Collapse whitespace and trim. #}
{% macro squash_spaces(expression) -%}
    trim(regexp_replace({{ expression }}, '\\s+', ' '))
{%- endmacro %}

{# Drop punctuation except hyphens. Letters of every alphabet are kept. #}
{% macro clean_name(column) -%}
    {{ squash_spaces("regexp_replace(" ~ remove_accents(column) ~ ", '[!-,./:-@[-`{-~’‘“”]', '')") }}
{%- endmacro %}

{# Same for comma-separated lists: keeps commas and drops language prefixes such as "en:". #}
{% macro clean_list(column) -%}
    {%- set no_prefix = "regexp_replace(lower(" ~ column ~ "), '(^|,)\\\\s*[a-z][a-z]:', '\\\\1')" -%}
    {{ squash_spaces("regexp_replace(" ~ remove_accents(no_prefix) ~ ", '[!-+./:-@[-`{-~’‘“”]', '')") }}
{%- endmacro %}
