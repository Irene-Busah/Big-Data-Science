## Tidying & Visualization
- Melt turns columns into rows. Example,

|    | Name  | Math | Science
| 0  | Alice | 90   |    85
| 1  | Bob   | 80   |    95
___________________________

    Name  Subject  Score
0  Alice     Math     90
1    Bob     Math     80
2  Alice  Science     85
3    Bob  Science     95


- Stack moves columns into new row index level. Unstack is the opposite of stack
Name        
Alice  Math       90
       Science    85
Bob    Math       80
       Science    95


- Pivot table reshapes and summarizes the table.
Subject  Math  Science
Name                    
Alice      90       85
Bob        80       95



