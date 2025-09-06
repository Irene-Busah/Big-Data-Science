# Check versions of the components of the Python stack

'''
If you already have miniconda or anaconda installed,
then execute the following two commands to update package versions to the latest

% conda update conda
% conda update python jupyter numpy scipy pandas matplotlib scikit-learn

'''

#Python
# import sys
# print( fmt % ("Python", sys.version))

# Below requests extension courtesy of Devansh Kukreja, S19 364 TA

# aid = input("Please enter your AndrewID: ")
# try:
# 	import requests
# 	r = requests.get('https://apis.scottylabs.org/directory/v1/andrewID/'+aid)
# 	aid = r.json()['first_name']
# except:
#	pass
#
# print("\n* Welcome to the course, %s!\n" % aid)
# print("Your Python environment is:\n ")

fmt = "%15s: %s"

import platform
print( fmt % ("Python", platform.python_version()))

modules = ['IPython', 'jupyterlab', 'numpy', 'scipy', 'pandas', 'matplotlib', 'seaborn', 'sklearn']


for module in modules:
    try:
            m = __import__(module)
            print( fmt % (module, m.__version__ ))
    except:        
            print( fmt % (module, 'error'))

print()
