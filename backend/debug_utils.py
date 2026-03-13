"""
Debug utilities for development/testing.
To disable debugging, set DEBUG environment variable to "0" or remove this import.
"""

import os


def init_debugpy(port: int = 5678, host: str = "0.0.0.0") -> None:
    """
    Initialize debugpy for remote debugging.
    
    Args:
        port: Debug port (default: 5678)
        host: Debug host (default: 0.0.0.0)
    
    Set DEBUG=1 environment variable to enable debugging.
    """
    if os.getenv("DEBUG", "0") != "1":
        return
    
    try:
        import debugpy
        debugpy.listen((host, port))
        print(f"Debugger listening on {host}:{port}. Waiting for debugger to attach...")
        debugpy.wait_for_client()
        print("Debugger attached!")
    except ImportError:
        print("debugpy not installed, skipping debugger initialization")
    except Exception as e:
        print(f"Failed to initialize debugger: {e}")
