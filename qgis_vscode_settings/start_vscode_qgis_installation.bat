@echo off
:: 1. Set the exact path to your QGIS 3.44.7 installation
SET QGIS_ROOT=C:\Program Files\QGIS 3.44.7

:: 2. Initialize the OSGeo4W environment (Essential for GDAL/PROJ DLLs)
IF EXIST "%QGIS_ROOT%\bin\o4w_env.bat" (
    CALL "%QGIS_ROOT%\bin\o4w_env.bat"
) ELSE (
    echo ERROR: QGIS 3.44.7 not found at %QGIS_ROOT%
    pause
    exit /b
)

:: 3. Set the path to your custom virtual environment
SET VENV_PATH=%~dp0venv_osgeo


: 4. Force PYTHONPATH and update PATH
SET PYTHONPATH=%VENV_PATH%\Lib\site-packages;%QGIS_ROOT%\apps\qgis\python;%QGIS_ROOT%\apps\Python312\Lib\site-packages

:: Add the Roaming Scripts folder so you can run hf.exe and tiny-agents.exe
SET PATH=%VENV_PATH%\Scripts;%QGIS_ROOT%\apps\qgis\bin;%QGIS_ROOT%\apps\Qt5\bin;C:\Users\mlc\AppData\Roaming\Python\Python312\Scripts;%PATH%

:: 5. Activate the venv_osgeo environment
IF EXIST "%VENV_PATH%\Scripts\activate.bat" (
    CALL "%VENV_PATH%\Scripts\activate.bat"
    echo [SUCCESS] venv_osgeo activated.
) ELSE (
    echo [WARNING] venv_osgeo folder not found in current directory.
    echo Please create it: "%QGIS_ROOT%\apps\Python312\python.exe" -m venv venv_osgeo --system-site-packages
)

:: 6. Launch VS Code
cd /d "%~dp0"
start "" code .

:: Inside VS Code, when you select your Python Interpreter, choose the one from the QGIS path (C:\Program Files\QGIS 3.44.7\bin\python3.exe). This will allow you to import qgis.core and other QGIS libraries in your Python scripts.  
:: Note: If you have multiple versions of Python or QGIS installed, make sure to adjust the paths accordingly. Also, ensure that you have the necessary permissions to access the QGIS installation directory.

:: 1st time: Create environment in the osgeow4 shell: 
:: cd /d "C:\Path\To\Your\Project"
:: "C:\Program Files\QGIS 3.44.7\apps\Python312\python.exe" -m venv venv_osgeo --system-site-packages


:: After running this batch file, you should be able to run your Python scripts that use QGIS libraries directly from VS Code without encountering import errors related to qgis.core.
:: python -m pip install --user -r requirements_osgeo.txt
:: Note: If you get a "Permission Denied" error, it means Python is trying to install to the Program Files folder. In that case, use python -m pip install --user -r requirements.txt to install them to your local user profile instead.