import fastavro
import io
import json # <-- Add this import!

def serialize_avro(schema_path, record):
    # Load the schema content as a standard Python dictionary (JSON object) first
    with open(schema_path, "r", encoding='utf-8') as f: 
        schema_dict = json.load(f)
        
    # Then pass the dictionary object to fastavro's parser
    schema = fastavro.parse_schema(schema_dict) 
    
    bytes_writer = io.BytesIO()
    fastavro.schemaless_writer(bytes_writer, schema, record)
    return bytes_writer.getvalue()

def deserialize_avro(schema_path, message_bytes):
    # Load the schema content as a standard Python dictionary (JSON object) first
    with open(schema_path, "r", encoding='utf-8') as f:
        schema_dict = json.load(f)
        
    schema = fastavro.parse_schema(schema_dict)
    
    bytes_reader = io.BytesIO(message_bytes)
    return fastavro.schemaless_reader(bytes_reader, schema)