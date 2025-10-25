from conf_class import Trigger_nba_nbo
import sys

def main(pipeline_to_update):
    
    agent_trigger = Trigger_nba_nbo()
    
    agent_trigger.trigger_pipeline(agent_trigger.GCP_PATH[pipeline_to_update]['bucket'])
      
#%%
if __name__ == "__main__":
    
    pipeline_to_update = sys.argv[1]
   
    main(pipeline_to_update)
