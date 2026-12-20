"""
Utility functions for downloading files and managing temporary resources.
"""

import subprocess
import tempfile
import os
from typing import Dict, Any

def download_file_from_url(url: str, file_suffix: str = '.tmp') -> Dict[str, Any]:
    """
    Download a file from a URL to a temporary local file.
    
    Args:
        url (str): The URL to download from
        file_suffix (str): File suffix for the temporary file
        
    Returns:
        dict: Dictionary containing 'local_path' and metadata
    """
    # Create a temporary file
    temp_file = tempfile.NamedTemporaryFile(suffix=file_suffix, delete=False)
    temp_file.close()
    
    try:
        # Download using curl
        download_cmd = [
            'curl', '-L', '-o', temp_file.name, url
        ]
        
        print(f"Downloading file from {url}")
        result = subprocess.run(download_cmd, check=True, capture_output=True, text=True)
        print("Download completed successfully.")
        
        # Verify file was downloaded
        if not os.path.exists(temp_file.name):
            raise Exception(f"File was not downloaded to {temp_file.name}")
            
        return {
            'local_path': temp_file.name,
            'file_size': os.path.getsize(temp_file.name)
        }
        
    except subprocess.CalledProcessError as e:
        print(f"Download failed with return code {e.returncode}")
        print(f"Error output: {e.stderr}")
        raise
    except Exception as e:
        print(f"An error occurred during download: {str(e)}")
        raise

def cleanup_temp_file(local_path: str) -> None:
    """
    Remove a temporary file.
    
    Args:
        local_path (str): Path to the temporary file to remove
    """
    try:
        if os.path.exists(local_path):
            os.unlink(local_path)
            print(f"Cleaned up temporary file: {local_path}")
    except Exception as e:
        print(f"Error cleaning up temporary file {local_path}: {str(e)}")