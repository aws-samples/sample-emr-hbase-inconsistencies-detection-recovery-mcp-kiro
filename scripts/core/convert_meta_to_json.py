#!/usr/bin/env python3
"""
HBase Scan Output to JSON Converter

Converts HBase shell scan output from a text file to structured JSON format.
This script parses the output of HBase shell 'scan' commands and converts
them into a JSON structure suitable for further processing or injection into
OpenSearch.

Usage:
    python convert_meta_to_json.py <input_file> <output_file>

Example:
    python convert_meta_to_json.py resources/example_query.txt meta.json

Input Format:
    The input file should contain HBase shell scan output with the format:
    ROW  COLUMN+CELL
    row_key column=family:qualifier, timestamp=..., value=...

Output Format:
    JSON array of objects with structure:
    {
        "row_key": "...",
        "columns": [
            {
                "column": "family:qualifier",
                "timestamp": "...",
                "value": "...",
                "value_object": {...}  // For complex values
            }
        ],
        "timestamps": {
            "qualifier": "..."
        }
    }
"""

import json
import sys
from typing import List, Dict, Union, Optional
from dataclasses import dataclass

@dataclass
class ColumnData:
    """Represents a single column entry in HBase metadata"""
    column: str
    timestamp: str
    value: Union[str, Dict]
    value_object: Optional[Dict] = None

@dataclass
class MetadataRecord:
    """Represents a complete HBase metadata record"""
    row_key: str
    columns: List[ColumnData]
    timestamps: Dict[str, str]

class HBaseScanParser:
    """Parse HBase shell scan output into structured format"""
    
    def __init__(self):
        self.result = []
        self.current_row = None
        self.start_parsing = False

    def parse_value(self, value: str) -> Union[str, Dict]:
        """Parse special value formats including complex objects and binary data"""
        # Handle complex object values like {ENCODED => value, NAME => value}
        if value.startswith('{') and value.endswith('}'):
            try:
                # Remove outer braces
                inner_value = value[1:-1].strip()
                
                # Parse key-value pairs
                result = {}
                pairs = []
                current_pair = ""
                in_quotes = False
                paren_count = 0
                
                # Split by commas, but respect quotes and nested structures
                for char in inner_value:
                    if char == "'" and paren_count == 0:
                        in_quotes = not in_quotes
                    elif char == '(' and not in_quotes:
                        paren_count += 1
                    elif char == ')' and not in_quotes:
                        paren_count -= 1
                    elif char == ',' and not in_quotes and paren_count == 0:
                        pairs.append(current_pair.strip())
                        current_pair = ""
                        continue
                    
                    current_pair += char
                
                # Add the last pair
                if current_pair.strip():
                    pairs.append(current_pair.strip())
                
                # Process each key-value pair
                for pair in pairs:
                    if '=>' in pair:
                        key_part, val_part = pair.split('=>', 1)
                        key = key_part.strip()
                        val = val_part.strip()
                        
                        # Remove quotes from values
                        if val.startswith("'") and val.endswith("'"):
                            val = val[1:-1]
                        
                        result[key] = val
                
                return result
            except Exception as e:
                print(f"Warning: Could not parse complex value '{value}': {e}")
                return value
        
        # Handle binary data (hex escape sequences)
        if '\\x' in value:
            return value  # Keep as-is for now, could decode if needed
        
        # Return plain string values
        return value

    def parse_line(self, line: str) -> None:
        """Parse a single line of HBase scan output"""
        # Start parsing when we see the header
        if line.strip() == "ROW  COLUMN+CELL":
            self.start_parsing = True
            return

        # Stop parsing when we see row(s) count
        if "row(s)" in line and line.strip().endswith("seconds"):
            self.start_parsing = False
            return

        # Skip if we haven't started parsing or we've finished parsing
        if not self.start_parsing:
            return

        # Skip empty lines and shell prompts
        if not line.strip() or line.strip().startswith("hbase:"):
            return

        try:
            line = line.strip()
            if line:
                # Split the line into row key and column information
                parts = line.split(' column=', 1)
                if len(parts) != 2:
                    return

                row_key = parts[0].strip()
                column_part = parts[1]

                # Split column part into components
                column_parts = column_part.split(', timestamp=', 1)
                if len(column_parts) != 2:
                    return

                column = column_parts[0]
                remaining = column_parts[1].split(', value=', 1)
                if len(remaining) != 2:
                    return

                timestamp = remaining[0]
                value = remaining[1]

                # If this is a new row key, create a new row entry
                if not self.current_row or self.current_row['row_key'] != row_key:
                    if self.current_row:
                        self.result.append(self.current_row)
                    self.current_row = {
                        'row_key': row_key,
                        'columns': [],
                        'timestamps': {}
                    }

                # Parse the value
                parsed_value = self.parse_value(value)
                
                # Create column entry
                column_entry = {
                    'column': column,
                    'timestamp': timestamp,
                    'value': value,  # Keep original value
                    'value_object': parsed_value if isinstance(parsed_value, dict) else None
                }
                
                self.current_row['columns'].append(column_entry)
                
                # Extract column name for timestamp tracking
                column_name = column.split(':')[-1] if ':' in column else column
                self.current_row['timestamps'][column_name] = timestamp

        except Exception as e:
            print(f"Error parsing line: {line}")
            print(f"Error details: {str(e)}")

    def get_result(self) -> List[Dict]:
        """Get the parsed results as a list of metadata records"""
        # Add the last row if it exists
        if self.current_row:
            self.result.append(self.current_row)
            self.current_row = None
        
        return self.result

def convert_scan_to_json(scan_output: str, output_file: str) -> bool:
    """Convert HBase scan results to JSON format"""
    parser = HBaseScanParser()

    try:
        print("Parsing scan output...")
        
        # Parse the scan output
        for line in scan_output.splitlines():
            parser.parse_line(line)

        # Get the final results
        results = parser.get_result()

        # Write to JSON file
        with open(output_file, 'w', encoding='utf-8') as f:
            json.dump(results, f, indent=2)

        print(f"Successfully converted scan results to {output_file}")
        print(f"Processed {len(results)} rows")
        
        # Print summary of what was parsed
        if results:
            print(f"Sample row keys: {[row['row_key'] for row in results[:3]]}")
            total_columns = sum(len(row['columns']) for row in results)
            print(f"Total columns processed: {total_columns}")

    except Exception as e:
        print(f"Error converting scan output: {str(e)}")
        return False

    return True

def convert_file_to_json(input_file: str, output_file: str) -> bool:
    """Convert HBase scan output from file to JSON format"""
    try:
        print(f"Reading scan output from file: {input_file}")
        
        with open(input_file, 'r', encoding='utf-8') as f:
            scan_output = f.read()
        
        return convert_scan_to_json(scan_output, output_file)
        
    except FileNotFoundError:
        print(f"Error: Input file '{input_file}' not found")
        return False
    except Exception as e:
        print(f"Error reading input file: {str(e)}")
        return False

def main():
    """Main function to handle command-line arguments and execute conversion"""
    # Check if correct number of arguments are provided
    if len(sys.argv) != 3:
        print("Usage:")
        print("  python convert_meta_to_json.py <input_file> <output_file>")
        print("")
        print("Description:")
        print("  Converts HBase shell scan output from a text file to JSON format.")
        print("  The input file should contain the output from 'scan' command in HBase shell.")
        print("")
        print("Arguments:")
        print("  input_file   Path to file containing HBase scan output")
        print("  output_file  Path where JSON output will be written")
        print("")
        print("Examples:")
        print("  python convert_meta_to_json.py example_query.txt meta.json")
        print("  python convert_meta_to_json.py hbase_meta_scan.txt output.json")
        print("")
        print("Input File Format:")
        print("  The input file should contain HBase shell scan output with format:")
        print("  ROW  COLUMN+CELL")
        print("  row_key column=family:qualifier, timestamp=..., value=...")
        sys.exit(1)

    input_file = sys.argv[1]
    output_file = sys.argv[2]
    
    print(f"\nHBase Scan to JSON Converter")
    print(f"============================")
    print(f"Input file:  {input_file}")
    print(f"Output file: {output_file}")
    print()
    
    if not convert_file_to_json(input_file, output_file):
        print("\n❌ Conversion failed!")
        sys.exit(1)

    print("\n✅ Conversion completed successfully!")

if __name__ == "__main__":
    main()
