import os
from pathlib import Path

import pandas


def pre():
    fields = {
        "id": [],
        "time": [],
        "longitude": [],
        "latitude": []
    }

    for root, dirs, files in os.walk("data/Geolife Trajectories 1.3/Data", topdown=False):
        for name in files[0:10]:
            if "plt" in name:
                timeid = int(name.split(".")[0])
                filepath = os.path.join(root, name)
                savepath = (
                        "./data/"+Path(filepath).parents[1].name
                        +  "/"
                )
                if not os.path.exists(savepath):
                    os.makedirs(savepath)
                with open(filepath) as fp:
                    lines = fp.readlines()
                    lines = lines[6:]
                    for i in range(0, len(lines)):
                        tempsplit = lines[i].split(",")
                        latitude = tempsplit[0]
                        longitude = tempsplit[1]
                        temptime = tempsplit[6]
                        fields["id"].append(timeid)
                        fields["latitude"].append(latitude)
                        fields["longitude"].append(longitude)
                        fields["time"].append(temptime[:-1])
                    pf = pandas.DataFrame(fields)
                    pf.to_csv(savepath + str(timeid) + ".csv", index=False, header=False)
                    fields = {
                        "id": [],
                        "time": [],
                        "longitude": [],
                        "latitude": []
                    }


# print(len(fields['id']))

pre()
