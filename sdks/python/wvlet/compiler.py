#
# Copyright 2024 wvlet.org
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

"""
Wvlet Compiler Module
====================

This module provides the core compiler functionality for the Wvlet Python SDK.
It handles native library loading and query compilation.
"""

from typing import Optional
import os
import json


def default_wvlet_home() -> str:
    """
    The base folder of the user's Wvlet files: WVLET_HOME, or ~/.wvlet.

    A relative WVLET_HOME fails, as in the wvlet command.
    """
    home = os.environ.get("WVLET_HOME", "")
    if not home.strip():
        return os.path.join(os.path.expanduser("~"), ".wvlet")
    if not os.path.isabs(home):
        raise ValueError(f"WVLET_HOME must be an absolute path, but is '{home}'")
    return home


class CompilationError(Exception):
    """
    Exception raised when a Wvlet query cannot be compiled.
    
    Attributes
    ----------
    message : str
        The error message describing what went wrong.
    line : int, optional
        The line number where the error occurred (if available).
    column : int, optional
        The column number where the error occurred (if available).
    """
    def __init__(self, message: str, line: int = None, column: int = None):
        self.message = message
        self.line = line
        self.column = column
        super().__init__(message)


from ._native import require_native_library, take_string


class WvletCompiler:
    """
    The main compiler class for Wvlet queries.
    
    This class provides the interface for compiling Wvlet queries into SQL
    using the native library for high performance.
    
    Attributes
    ----------
    target : str, optional
        The default target SQL dialect for compilation.
    
    Examples
    --------
    Create a compiler with default settings:
    
    >>> compiler = WvletCompiler()
    >>> sql = compiler.compile("from users select *")
    
    Create a compiler for a specific target:
    
    >>> trino_compiler = WvletCompiler(target="trino")
    >>> sql = trino_compiler.compile("from logs select count(*)")
    """

    def __init__(self, 
                 target: Optional[str] = None,
                 wvlet_home: Optional[str] = None):
        """
        Initialize the WvletCompiler.

        Parameters
        ----------
        target : str, optional
            Default target SQL dialect for compilation. Valid values:
            - "duckdb": DuckDB SQL dialect
            - "trino": Trino/Presto SQL dialect
            - None: Use default SQL dialect
        wvlet_home : str, optional
            Path to Wvlet home directory. Defaults to WVLET_HOME, or ~/.wvlet.
            This parameter is reserved for future functionality such as:
            - Caching compiled queries for performance
            - Storing user-defined catalogs and configurations
            - Managing local schema information
            Currently not used by the Python SDK.
        
        Raises
        ------
        NotImplementedError
            If the native library is not available for the current platform.
        """
        self.target = target
        self.wvlet_home = wvlet_home or default_wvlet_home()
        
        self._lib = require_native_library()

    def compile(self, query: str, target: Optional[str] = None) -> str:
        """
        Compile a Wvlet query to SQL.

        Parameters
        ----------
        query : str
            The Wvlet query string to compile. Supports the full Wvlet syntax
            including models, joins, aggregations, window functions, etc.
        target : str, optional
            Override the default target SQL dialect for this compilation.
            If not specified, uses the target set during initialization.

        Returns
        -------
        str
            The compiled SQL query string. Empty if the text has only definitions,
            such as a ``model``.

        Raises
        ------
        CompilationError
            If the query has syntax errors or cannot be compiled.
            
        Examples
        --------
        Basic compilation:
        
        >>> compiler = WvletCompiler()
        >>> sql = compiler.compile("from users select name, email")
        >>> print(sql)
        SELECT name, email FROM users
        
        Override target for specific query:
        
        >>> compiler = WvletCompiler(target="duckdb")
        >>> sql = compiler.compile("from logs select *", target="trino")
        
        Notes
        -----
        The compilation is stateless - each call to compile() is independent.
        """
        # Use provided target or fall back to instance default
        compilation_target = target or self.target
        
        # Use native library
        args = ["-q", query]
        if compilation_target:
            args.extend(["--target", compilation_target])
        
        # Call native function
        args_json = json.dumps(args).encode('utf-8')
        response = json.loads(take_string(self._lib.wvlet_compile_query_json(args_json)))
        if not response["success"]:
            error = response["error"]
            location = error.get("location") or {}
            raise CompilationError(error["message"], location.get("line"), location.get("column"))
        return response.get("sql") or ""
