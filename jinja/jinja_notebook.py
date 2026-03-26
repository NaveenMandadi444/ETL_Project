# Databricks notebook source
pip install jinja2

# COMMAND ----------

parameters=[
    {
        "table":"spotify_cata.silver.factstream",
        "alias":"factstream",
        "cols":"factstream.stream_id,factstream.listen_duration"
     },
    {
        "table":"spotify_cata.silver.dimuser",
        "alias":"dimuser",
        "cols":"dimuser.user_id,dimuser.user_name",
        "condition":"factstream.user_id = dimuser.user_id"
     },
     {
        "table":"spotify_cata.silver.dimtrack",
        "alias":"dimtrack",
        "cols":"dimtrack.track_id,dimtrack.track_name",
        "condition":"factstream.track_id = dimtrack.track_id"
     }
]

# COMMAND ----------

from jinja2 import Template


# COMMAND ----------

querytext="""

        SELECT
            {% for param in parameters %}
                 {{param.cols}}
                 {% if not loop.last%}
                    ,
                  {% endif %}
            {% endfor %}
        FROM
           {% for param in parameters %}
               {% if loop.first %}
                 {{param.table}} as {{param.alias}}
                {% endif %}
           {% endfor %}
           
             {% for param in parameters %}
                 {% if not loop.first %}
                 LEFT JOIN
                   {{param.table}} as {{param.alias}}
                        ON {{param.condition}}
                 {% endif %}
                
           {% endfor %}
          
"""

# COMMAND ----------

jinja_sql_str=Template(querytext)  # Ensure all 'if' blocks in 'querytext' are properly closed with 'endif'
query=jinja_sql_str.render(parameters=parameters)
print(query)

# COMMAND ----------

display(spark.sql(query)) # Ensure 'query' is a properly formatted SQL string with correct quoting

# COMMAND ----------

