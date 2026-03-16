import os
import datetime
import logging
import sys


class SafeStreamHandler(logging.StreamHandler):
    """Ignore transient console stream failures and keep file logging alive."""

    def handleError(self, record):
        exc_type, exc, _ = sys.exc_info()
        if isinstance(exc, OSError):
            return
        super().handleError(record)

def setup_logger(logs_directory, log_name):
    """
    Set up logging configuration with file and console output.
    
    Parameters:
    logs_directory (str): Path to the directory where log files will be stored.
    
    Returns:
    logging.Logger: Configured logger instance.
    """
    # Create logs directory if it doesn't exist
    os.makedirs(logs_directory, exist_ok=True)

    # Define log filename
    log_filename = os.path.join(
        logs_directory,
        f"{log_name}_{datetime.datetime.now().strftime('%Y-%m-%d')}.log"
    )

    # Setup file handler with UTF-8 encoding
    file_handler = logging.FileHandler(log_filename, mode='a', encoding='utf-8')
    formatter = logging.Formatter('%(asctime)s - %(levelname)s - %(message)s')
    file_handler.setFormatter(formatter)

    # Configure the logger
    logger = logging.getLogger()
    logger.setLevel(logging.INFO)
    logger.handlers = []  # Clear existing handlers to avoid duplicate logs
    logger.addHandler(file_handler)

    # Console output
    stream_handler = SafeStreamHandler(sys.stdout)
    stream_handler.setFormatter(formatter)
    logger.addHandler(stream_handler)

    return logger
