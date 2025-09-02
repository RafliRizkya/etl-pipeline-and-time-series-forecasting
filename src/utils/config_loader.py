import yaml
import os
import logging
from datetime import datetime
from airflow.models import Variable

# Setup logging biar debug kelihatan di Airflow log
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

def load_table_config():
    """
    Load table configuration from YAML file
    Returns tuple of (table_configs, extract_templates)
    """
    # ✅ FIX: Path yang reliable di Docker environment
    config_path = '/opt/airflow/config/tables.yaml'
    
    # Fallback ke relative path jika absolute tidak ada
    if not os.path.exists(config_path):
        config_path = os.path.join(os.path.dirname(__file__), '../../config/tables.yaml')
        logger.warning(f"Using fallback path: {config_path}")
    
    try:
        logger.info(f"Loading config from: {config_path}")
        
        if not os.path.exists(config_path):
            logger.error(f"Config file not found: {config_path}")
            return {}, {}
            
        with open(config_path, 'r', encoding='utf-8') as file:
            config = yaml.safe_load(file)
        
        # Ambil table configs tables.yaml dari key 'tables'
        table_configs = config.get('tables', {})
        extract_templates = config.get('extract_templates', {})
        
        logger.info(f"✅ Loaded {len(table_configs)} table configs")
        logger.info(f"Table configs: {list(table_configs.keys())}")
        
        return table_configs, extract_templates
        
    except Exception as e:
        logger.error(f"❌ Error loading table config: {e}", exc_info=True)
        return {}, {}